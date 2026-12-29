import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from app.utils.path_utils import app_root, data_root
from app.utils.single_instance import SingleInstance
from app.services.app_config_service import AppConfig, AppConfigService


class PlatformTests(unittest.TestCase):
    def test_failed_proxy_startup_captures_output(self):
        from collections import deque
        from app.services.proxy_service import ProxyService, ProxyConfig
        with tempfile.TemporaryDirectory() as temp, patch.dict(os.environ, CODEX_SESSION_DATA_DIR=temp):
            proxy = ProxyService(ProxyConfig(host="127.0.0.1", port=0, use_upstream_proxy=False))
            proxy._resolve_mitmdump_command = lambda: [
                sys.executable, "-c", "import sys;print('模拟加载失败',file=sys.stderr);sys.exit(7)"]
            tail = deque(maxlen=16)
            ok, error = proxy.run(startup_log=tail)
            self.assertFalse(ok)
            self.assertIn("7", error)
            self.assertIn("模拟加载失败", "".join(tail))
            self.assertIsNone(proxy.process)

    def test_bad_download_cannot_start_update(self):
        import io
        from unittest.mock import Mock
        from app.ui.proxy_window import ProxyWindow
        with tempfile.TemporaryDirectory() as temp:
            window = ProxyWindow.__new__(ProxyWindow)
            response = io.BytesIO(b"damaged")
            response.headers = {}
            window._updates_dir = lambda: Path(temp)
            window._open_update_url = Mock(return_value=response)
            window._post_ui = lambda fn: fn()
            window._update_digest = "sha256:" + "0" * 64
            window._finish_download_update = Mock()
            window._download_update_worker("test.zip", "https://example.invalid/test")
            self.assertIn("校验失败", window._finish_download_update.call_args.args[1])
            self.assertEqual(list(Path(temp).iterdir()), [])

    def test_windows_update_wait_timeout_aborts_copy(self):
        from app.ui.proxy_window import ProxyWindow
        with tempfile.TemporaryDirectory() as temp, patch.dict(os.environ, CODEX_SESSION_DATA_DIR=temp), \
                patch("app.ui.proxy_window.app_root", return_value=Path(temp)):
            window = ProxyWindow.__new__(ProxyWindow)
            script = window._write_update_script(Path(temp) / "测试").read_text("utf8")
            wait = script.split("GEQ 120", 1)[1].split("timeout /t", 1)[0]
            self.assertIn("exit /b 1", wait)
            self.assertNotIn("goto continue_update", script)

    def test_mac_update_failure_preserves_previous_app(self):
        import subprocess
        from app.services.platform_update import start_mac_update
        with tempfile.TemporaryDirectory() as temp:
            current = Path(temp) / "测试.app/Contents/MacOS/CodexSeesionManager"
            current.parent.mkdir(parents=True)
            current.write_text("原始版本", encoding="utf8")
            with patch.object(sys, "platform", "darwin"), patch.object(sys, "executable", str(current)), \
                    patch.object(sys, "frozen", True, create=True), patch("subprocess.Popen") as launch, \
                    patch("subprocess.run", side_effect=subprocess.CalledProcessError(1, "ditto")):
                with self.assertRaises(RuntimeError):
                    start_mac_update(Path(temp) / "test.zip")
                launch.assert_not_called()
            self.assertEqual(current.read_text("utf8"), "原始版本")
            self.assertFalse(list(Path(temp).glob(".csm-update-*")))

    @unittest.skipUnless(sys.platform == "darwin", "需要 macOS 的更新脚本环境")
    def test_mac_update_swap_and_rollback(self):
        import subprocess
        from app.services.platform_update import start_mac_update

        def fake_unpack(archive, stage):
            new = stage / "CodexSeesionManager.app"
            new.mkdir()
            (new / "version").write_text("新版", encoding="utf8")
            return new

        for success in (True, False):
            with self.subTest(success=success), tempfile.TemporaryDirectory(prefix="更新 测试-") as temp:
                directory = Path(temp).resolve()
                app = directory / "测试.app"
                current = app / "Contents/MacOS/CodexSeesionManager"
                current.parent.mkdir(parents=True)
                current.touch()
                (app / "version").write_text("旧版", encoding="utf8")
                with patch.object(sys, "executable", str(current)), patch.object(sys, "frozen", True, create=True), \
                        patch("app.services.platform_update.verify_mac_archive", fake_unpack), \
                        patch("subprocess.Popen") as launch:
                    start_mac_update(directory / "update.zip")
                command, = launch.call_args.args
                # 不等待真实进程，不启动任何应用。只验证临时目录中的替换与恢复。
                command[2] = command[2].replace('kill -0 "$1"', 'false').replace(
                    "/usr/bin/open", "/usr/bin/true" if success else "/usr/bin/false")
                result = subprocess.run(command, cwd=launch.call_args.kwargs["cwd"], timeout=10)
                self.assertEqual(result.returncode == 0, success)
                self.assertEqual((app / "version").read_text("utf8"), "新版" if success else "旧版")
                self.assertEqual(current.exists(), not success)

    def test_owned_connection_only(self):
        import asyncio
        from unittest.mock import Mock
        from app.services import proxy_logger_addon as proxy

        async def verify():
            addon = proxy.ProxyLoggerAddon.__new__(proxy.ProxyLoggerAddon)
            addon._first_text_loop = asyncio.get_running_loop()
            client, unrelated = Mock(id="old"), Mock(id="other")
            writer = Mock()
            writer.is_closing.return_value = False
            handler = Mock(transports={client: Mock(writer=writer)})
            with patch.object(proxy, "ctx") as ctx:
                ctx.master.addons.get.return_value.connections = {"old": handler}
                self.assertFalse(addon._close_owned_connection(unrelated))
                self.assertTrue(await asyncio.to_thread(addon._close_owned_connection, client))
                writer.close.assert_called_once()

        asyncio.run(verify())

    def test_old_portable_auth(self):
        import json
        from app.models import LoadStrategy
        from app.services.auth_sync_service import AuthSyncService
        from app.services.codex_local_config_service import CodexLocalConfigService
        with tempfile.TemporaryDirectory() as temp, patch.dict(
                os.environ, CODEX_SESSION_DATA_DIR=temp, CODEX_HOME=str(Path(temp) / "用户")):
            service = AuthSyncService()
            service.source_path.parent.mkdir()
            self.assertEqual(service.source_path, CodexLocalConfigService().auth_path)
            service.save_logged_in_auth_file({"tokens": {"refresh_token": "refresh",
                                                        "access_token": "access", "account_id": "mock"}})
            self.assertTrue(service.set_auth_note("refresh", "旧版备注")[0])
            self.assertTrue(service.set_auth_load_strategy("refresh", LoadStrategy.PRIORITY)[0])
            restored = AuthSyncService()
            self.assertTrue(restored.activate_auth_file("refresh")[0])
            row, = restored.list_auth_rows()
            self.assertEqual((row.note, row.load_strategy), ("旧版备注", LoadStrategy.PRIORITY))
            self.assertNotIn("_codex_session_manager", json.loads(restored.source_path.read_text("utf8")))

    def test_quota_sync_and_load_mark(self):
        import io
        import json
        import tkinter as tk
        from contextlib import redirect_stdout
        from app.models import LoadStrategy
        from app.ui.proxy_window import ProxyWindow

        quotas = {"a": 80, "b": 40, "c": 99}

        def fetch(request, timeout):
            account = request.get_header("Chatgpt-account-id")
            primary = {"used_percent": 100 - quotas[account]}
            if account == "b":
                primary["reset_at"] = 1893456000
            return io.BytesIO(json.dumps({
                "email": f"{account}@test.invalid", "plan_type": "plus",
                "rate_limit": {"primary_window": primary, "secondary_window": {"used_percent": 10}},
            }).encode())

        with tempfile.TemporaryDirectory() as temp, patch.dict(
                os.environ, CODEX_SESSION_DATA_DIR=temp, CODEX_HOME=str(Path(temp) / ".codex")):
            root = tk.Tk()
            root.withdraw()
            self.addCleanup(root.destroy)
            window = ProxyWindow(root, remote_port=0, ui_check=True)
            service = window.auth_sync_service
            service.source_path.parent.mkdir(exist_ok=True)
            for key in quotas:
                service.save_logged_in_auth_file({"tokens": {"account_id": key, "access_token": f"access-{key}",
                                                            "refresh_token": f"private-{key}"}})
            self.assertTrue(service.activate_auth_file("private-a")[0])
            self.assertTrue(service.set_auth_load_strategy("private-b", LoadStrategy.PRIORITY)[0])
            self.assertTrue(service.set_auth_load_strategy("private-c", LoadStrategy.DISABLED)[0])
            usage = window.auth_usage_service
            output = io.StringIO()
            with patch("app.utils.chatgpt_usage_fetcher.urlopen", side_effect=fetch), redirect_stdout(output):
                for target in ("b", "a"):
                    self.assertEqual(len(usage._refresh_once()), 3)
                    self.assertTrue(window._apply_pending_quota_items())
                    window._recompute_auto_load_target(targeted_timeout=True)
                    self.assertEqual(window._get_auto_load_marks(), ("private-a", f"private-{target}"))
                    rows = {row.account_id: window.auth_tree.set(item)
                            for item, row in window._auth_rows_by_item.items()}
                    self.assertEqual(rows["a"]["currentMark"], "★")
                    self.assertEqual(rows["a"]["quotaRefreshTime"], "")
                    self.assertTrue(rows["b"]["quotaRefreshTime"])
                    self.assertEqual(usage.quota_refresh_time_5h_snapshot()["private-b"], "2030-01-01 08:00:00")
                    self.assertEqual(window._quota_priority(rows["b"]["quota"]), quotas["b"])
                    self.assertEqual(rows["b"]["loadStrategy"], "优先")
                    self.assertEqual(rows["c"]["loadStrategy"], "禁用")
                    self.assertEqual(rows["b"]["planType"], "plus")
                    self.assertEqual([key for key in rows if rows[key]["loadMark"] == "●"], [target])
                    if target == "b":
                        self.assertTrue(service.increment_traffic_by_access_token(window._get_auto_load_target_access_token()))
                        quotas["b"] = 0
            self.assertEqual({r.account_id: r.traffic for r in service.list_auth_rows()}, {"a": 0, "b": 1, "c": 0})
            self.assertNotIn("private-", output.getvalue())

    def test_ui_initialization(self):
        import tkinter as tk
        from app.ui.proxy_window import ProxyWindow
        with tempfile.TemporaryDirectory() as temp, patch.dict(
                os.environ, CODEX_SESSION_DATA_DIR=temp, CODEX_HOME=str(Path(temp) / ".codex")):
            root = tk.Tk()
            root.withdraw()
            try:
                with patch.object(ProxyWindow, "_start_auto_load_control_server", side_effect=AssertionError):
                    window = ProxyWindow(root, remote_port=0, ui_check=True)
                    root.update_idletasks()
                    self.assertTrue(window.auth_tree.winfo_exists())
                    self.assertIsNone(window.service.process)
                    if sys.platform == "darwin":
                        try:
                            window._add_tray_icon()
                            self.assertTrue(window._tray_icon.ensure_registered())
                        finally:
                            window._remove_tray_icon()
            finally:
                root.destroy()

    def test_mac_app_discovery(self):
        import plistlib
        from app.services.macos_launch import installations
        with tempfile.TemporaryDirectory() as temp, patch.object(Path, "home", return_value=Path(temp)):
            bundle = Path(temp) / "Applications/Codex.app"
            binary = bundle / "Contents/MacOS/Codex"
            binary.parent.mkdir(parents=True)
            binary.touch(mode=0o755)
            (bundle / "Contents/Info.plist").write_bytes(plistlib.dumps({
                "CFBundleExecutable": "Codex", "CFBundleShortVersionString": "1.2.3"}))
            self.assertIn(("Codex", binary, bundle, "1.2.3"), list(installations()))

    def test_mac_bootstrap_shared_server_uses_official_cli(self):
        from app.services.macos_launch import bootstrap_shared_server
        with tempfile.TemporaryDirectory() as temp, patch.dict(os.environ, CODEX_HOME=temp), \
                patch("subprocess.run") as run:
            bundle = Path(temp) / "Codex.app"
            cli = bundle / "Contents/Resources/codex"
            cli.parent.mkdir(parents=True)
            cli.touch(mode=0o755)
            run.return_value.returncode = 0
            self.assertTrue(bootstrap_shared_server(bundle, home=Path(temp))[0])
            self.assertEqual(run.call_args.args[0][1:], ["app-server", "daemon", "bootstrap", "--remote-control"])

    def test_diagnostics_excludes_paths_and_passwords(self):
        from app.services.self_test import diagnostics
        from unittest.mock import Mock
        proxy = Mock(process=None, password="secret-value")
        proxy._proxy_logger_script.return_value = Path("private/test.py")
        proxy.is_certificate_installed.return_value = False
        report = diagnostics(proxy)
        self.assertNotIn("private", str(report))
        self.assertNotIn("secret-value", str(report))
        self.assertFalse(report["代理进程运行中"])

    def test_exact_archive(self):
        from app.services.platform_update import select_asset
        assets = [{"name": f"CodexSeesionManager-1.2.3-{target}.zip",
                   "browser_download_url": "https://example.invalid/test",
                   "digest": "sha256:" + "a" * 64}
                  for target in ("windows-x64", "macos-arm64", "macos-x64")]
        payload = {"tag_name": "1.2.3", "assets": assets}
        for index, (system, cpu) in enumerate([("win32", "AMD64"), ("darwin", "arm64"),
                                               ("darwin", "x86_64"), ("darwin", "unknown")]):
            with patch.object(sys, "platform", system), patch("platform.machine", return_value=cpu):
                self.assertIs(select_asset(payload), assets[index] if index < 3 else None)
                self.assertIsNone(select_asset(dict(payload, tag_name="2.0.0")))
                self.assertIsNone(select_asset(dict(payload, assets=[dict(a, digest=None) for a in assets])))

    def test_layout(self):
        with patch.dict(os.environ, CODEX_SESSION_DATA_DIR=""):
            with patch.object(sys, "platform", "win32"):
                self.assertEqual(data_root(), app_root())
            with patch.object(sys, "platform", "darwin"):
                self.assertEqual(data_root(), Path.home() / "Library/Application Support/CodexSeesionManager")

    def test_portable_config(self):
        with tempfile.TemporaryDirectory(prefix="中文 路径") as temp, patch.dict(
                os.environ, CODEX_SESSION_DATA_DIR=temp):
            store = AppConfigService()
            self.assertEqual(store.config_path.parent, Path(temp).resolve())
            store.save(AppConfig(port=12345))
            self.assertEqual(store.load().port, 12345)

    def test_instance(self):
        with tempfile.TemporaryDirectory() as temp:
            first, second = SingleInstance(Path(temp)), SingleInstance(Path(temp))
            try:
                self.assertTrue(first.acquire())
                self.assertFalse(second.acquire())
            finally:
                second.close()
                first.close()
            try:
                self.assertTrue(second.acquire())
            finally:
                second.close()
