"""只在临时目录与回环地址运行打包自检。"""
import asyncio
from collections import deque
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import subprocess
import tempfile
import platform
import sys


def diagnostics(proxy):
    from app.services.mosquitto_broker import find_mosquitto
    from app.version import APP_VERSION
    from app.utils.path_utils import data_root
    report = {"版本": APP_VERSION, "系统": platform.system(), "架构": platform.machine(),
              "系统版本": platform.mac_ver()[0] if sys.platform == "darwin" else platform.release(),
              "数据目录可写": os.access(data_root(), os.W_OK),
              "代理进程运行中": bool(proxy.process and proxy.process.poll() is None),
              "代理插件存在": proxy._proxy_logger_script().is_file(),
              "Mosquitto 存在": find_mosquitto() is not None}
    try:
        report["代理证书受信任"] = proxy.is_certificate_installed()
    except (OSError, subprocess.SubprocessError):
        report["代理证书受信任"] = "检查失败"
    return report


def _port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def _broker(directory):
    from app.services.mosquitto_broker import MosquittoBroker
    broker = MosquittoBroker(directory, _port(), "check", secrets.token_hex(20), "127.0.0.1")
    try:
        await broker.start()
    finally:
        await broker.shutdown()


def run():
    with tempfile.TemporaryDirectory(prefix="csm-check-") as temp:
        directory = Path(temp)
        os.environ.update(HOME=temp, USERPROFILE=temp, CODEX_SESSION_DATA_DIR=temp,
                          CODEX_HOME=str(directory / ".codex"),
                          CODEX_TOKEN_LEDGER_PATH=str(directory / "ledger.sqlite3"))
        os.environ.pop("AUTOLOAD_CONTROL_PORT", None)
        from app.services.proxy_service import ProxyConfig, ProxyService
        from app.services.mosquitto_broker import find_mosquitto
        from app.utils.path_utils import app_root
        from app.version import APP_VERSION
        import tkinter as tk
        from app.ui.proxy_window import ProxyWindow
        if sys.platform == "darwin":
            from app.services.mac_status_bridge import StatusBridge
            from websockets.asyncio.client import unix_connect
            from keyring.backends.macOS import Keyring
        root = tk.Tk()
        root.withdraw()
        try:
            window = ProxyWindow(root, remote_port=0, ui_check=True)
            if not window._get_icon_path().is_file():
                raise RuntimeError("缺少托盘图标")
            window._load_tray_icon().load()
            root.update_idletasks()
        finally:
            root.destroy()
        db = sqlite3.connect(directory / "check.sqlite3")
        try:
            db.execute("CREATE TABLE test (id INTEGER)")
        finally:
            db.close()
        binary = find_mosquitto()
        if not binary or not binary.is_relative_to(app_root()):
            raise RuntimeError("缺少内置 Mosquitto")
        asyncio.run(_broker(directory))
        proxy = ProxyService(ProxyConfig(host="127.0.0.1", port=_port(), use_upstream_proxy=False))
        command = proxy._resolve_mitmdump_command()
        if Path(command[0]).parent != app_root() or not proxy._proxy_logger_script().is_file():
            raise RuntimeError("代理资源缺失")
        subprocess.run([*command, "--version"], check=True, timeout=30)
        try:
            recent = deque(maxlen=16)
            ok, error = proxy.run(startup_log=recent)
            if not ok or not proxy.certificate_files()["cer"].is_file():
                detail = "".join(recent)[-2000:]
                raise RuntimeError((error or "临时证书未生成") + (f"\n{detail}" if detail else ""))
            with socket.create_connection(("127.0.0.1", proxy.config.port), timeout=3):
                pass
        finally:
            child = proxy.process
            if child is not None and child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
        print(f"自检通过 {APP_VERSION}", flush=True)
