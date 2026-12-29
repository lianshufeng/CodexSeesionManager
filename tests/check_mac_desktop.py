"""只在一次性 macOS runner 上检查官方桌面应用。无账户、无会话内容、无控制请求。"""
import asyncio
import os
from pathlib import Path
import plistlib
import subprocess
import sys
import tempfile

import psutil
from app.services.mac_stdio import bundled_cli, shared_environment

from app.services.mac_shared_server import (SharedRPC, connections, desktop_paths, desktop_process,
                                            discover, open_shared, shared_path)


async def inspect(app, *, cli=None, adapted=False):
    info = plistlib.loads((app / "Contents/Info.plist").read_bytes())
    binary = app / "Contents/MacOS" / info["CFBundleExecutable"]
    version = info["CFBundleShortVersionString"]
    # 官方桌面端会在退出后异步清理插件缓存。清理竞态不应把共享验证结果判为失败。
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="csm-profile-",
                                     ignore_cleanup_errors=True) as temp:
        env = {"HOME": temp, "CFFIXED_USER_HOME": temp, "CODEX_HOME": f"{temp}/.codex",
               "PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "TMPDIR": temp, "GIT_ALLOW_PROTOCOL": "file"}
        Path(env["CODEX_HOME"]).mkdir(mode=0o700)
        observed_cli = None
        if adapted:
            os.environ["CODEX_SESSION_DATA_DIR"] = temp
            if cli.is_relative_to(app.resolve()) and bundled_cli(binary) != cli:
                raise RuntimeError("共享启动选择的 CLI 与桌面端实际使用的 CLI 不一致")
            env = shared_environment(binary, env)
            env["CSM_TEST_DESKTOP_TRACE"] = "1"
        elif cli is not None:
            server = await asyncio.create_subprocess_exec(
                str(cli), "app-server", "--listen", "unix://", env=env, cwd=temp,
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            control = Path(env["CODEX_HOME"]) / "app-server-control/app-server-control.sock"
            for _ in range(100):
                if control.is_socket() or server.returncode is not None:
                    break
                await asyncio.sleep(.1)
            if not control.is_socket():
                await cleanup(server)
                print("::error::Official Unix listener unavailable")
                return False, None
        child = await asyncio.create_subprocess_exec(
            str(binary), f"--user-data-dir={temp}/profile", env=env, cwd=temp,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        modes = set()
        try:
            desktop = psutil.Process(child.pid)
            # 桌面首次启动可能仍在安装运行时，给共享握手留出额外时间。
            for _ in range(480 if adapted else 60):
                await asyncio.sleep(.25 if adapted else 1)
                if child.returncode is not None:
                    modes.add("desktop-exited")
                    break
                adapters = set()
                if adapted:
                    for marker in Path(temp).glob("launcher-pid-*-*"):
                        _, _, adapter_pid, parent_pid = marker.name.split("-")
                        modes.add("direct-parent" if int(parent_pid) == child.pid else "indirect-parent")
                        if psutil.pid_exists(int(adapter_pid)):
                            modes.add("adapter-alive")
                            try:
                                parents = psutil.Process(int(adapter_pid)).parents()
                                modes.add("desktop-ancestor" if desktop in parents else "outside-desktop-tree")
                            except psutil.Error as exc:
                                modes.add(type(exc).__name__)
                for proc in desktop.children(recursive=True):
                    try:
                        args = proc.cmdline()
                        if "--mac-shared-stdio" in args:
                            adapters.add(proc.pid)
                            modes.add("stdio-adapter")
                            if Path(proc.exe()).resolve() == Path(sys.executable).resolve():
                                modes.add("adapter-executable")
                            if desktop_process(desktop):
                                modes.add("desktop-recognized")
                            if any(Path(p).name == "server.ready" for p in connections(proc, "laddr")):
                                modes.add("handshake")
                            for candidate in proc.children():
                                if "app-server" not in candidate.cmdline():
                                    continue
                                modes.add("server-running")
                                if candidate.name() == "codex":
                                    modes.add("server-name")
                                if connections(proc, "raddr") & connections(candidate, "laddr"):
                                    modes.add("common-socket")
                                if desktop_paths(desktop, candidate):
                                    modes.add("address-resolved")
                                    try:
                                        shared_path(desktop, candidate)
                                    except RuntimeError as exc:
                                        modes.add(str(exc))
                                    else:
                                        modes.add("identity-verified")
                        if "app-server" in args and Path(proc.exe()).name.lower() == "codex":
                            path = Path(proc.exe()).resolve()
                            if path.is_relative_to(app.resolve()):
                                if observed_cli is None:
                                    print(f"::notice::Signed desktop CLI {path.relative_to(app.resolve())}")
                                observed_cli = path
                            elif not modes:
                                print("::notice::Desktop CLI is outside the signed bundle")
                            mode = "default-stdio"
                            if "proxy" in args:
                                mode = "proxy"
                            for i, arg in enumerate(args):
                                if arg == "--listen" and i + 1 < len(args):
                                    arg = args[i + 1]
                                elif arg.startswith("--listen="):
                                    arg = arg.split("=", 1)[1]
                                else:
                                    continue
                                mode = next((p for p in ("unix", "ws", "stdio", "off") if arg.startswith(p)), "other")
                            modes.add(mode)
                    except psutil.Error as exc:
                        modes.add(type(exc).__name__)
                if not desktop_paths(desktop):
                    continue
                for pid, _, owner, _ in discover():
                    if owner != child.pid or (cli is not None and not adapted and pid != server.pid):
                        continue
                    if adapted and psutil.Process(pid).ppid() not in adapters:
                        continue
                    ws, _ = await open_shared(desktop, psutil.Process(pid))
                    rpc = SharedRPC(ws)
                    listener = asyncio.create_task(rpc.receive())
                    try:
                        await rpc.initialize()
                        await rpc.loaded()
                        print(f"::notice::Desktop {version} shared PID verified with official API")
                        return True, observed_cli
                    finally:
                        listener.cancel()
                        await asyncio.gather(listener, return_exceptions=True)
                        await ws.close()
            if adapted:
                modes.update(p.name for p in Path(temp).glob("launcher-*") if not p.name.startswith("launcher-pid-"))
            print(f"::warning::Desktop {version} sharing NOT verified. Observed transports: {sorted(modes)}")
            return False, observed_cli
        finally:
            await cleanup(child)
            if cli is not None and not adapted:
                await cleanup(server)


async def cleanup(child):
    if child.returncode is None:
        child.terminate()
        try:
            await asyncio.wait_for(child.wait(), 8)
        except TimeoutError:
            child.kill()
            await child.wait()


if __name__ == "__main__":
    if sys.platform != "darwin" or os.getenv("GITHUB_ACTIONS") != "true":
        sys.exit("仅用于隔离的 macOS CI")
    app = Path(sys.argv[1])
    verified, cli = asyncio.run(inspect(app))
    if not verified:
        if cli is None:
            cli = Path(os.environ["CSM_TEST_CODEX"])
            print("::notice::Using pinned official CLI only for the isolated listener check")
        print("::notice::Checking automatic desktop discovery without changing the desktop CLI")
        if not asyncio.run(inspect(app, cli=cli))[0]:
            print("::notice::Testing desktop stdio adapter with private Unix socket")
            if manager := os.environ.get("CSM_TEST_MANAGER"):
                sys.executable = manager
                sys.frozen = True
            try:
                verified, _ = asyncio.run(inspect(app, cli=cli, adapted=True))
            except Exception as exc:
                import traceback
                frame = traceback.extract_tb(exc.__traceback__)[-1]
                detail = str(exc) if type(exc) is RuntimeError and frame.filename.endswith(
                    ("mac_stdio.py", "check_mac_desktop.py", "mac_shared_server.py")) else ""
                print(f"::error::Shared startup {type(exc).__name__} in {Path(frame.filename).name}:{frame.lineno} {detail}")
                sys.exit(1)
            if not verified:
                print("::error::No verified shared desktop App Server. Release blocked.")
                sys.exit(1)
