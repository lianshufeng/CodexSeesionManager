"""只在一次性 macOS runner 上检查官方桌面应用。无账户、无会话内容、无控制请求。"""
import asyncio
import os
from pathlib import Path
import plistlib
import subprocess
import sys
import tempfile

import psutil

from app.services.mac_shared_server import SharedRPC, desktop_paths, discover, open_shared


async def inspect(app, *, cli=None):
    info = plistlib.loads((app / "Contents/Info.plist").read_bytes())
    binary = app / "Contents/MacOS" / info["CFBundleExecutable"]
    version = info["CFBundleShortVersionString"]
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="csm-profile-") as temp:
        env = {"HOME": temp, "CFFIXED_USER_HOME": temp, "CODEX_HOME": f"{temp}/.codex",
               "PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "TMPDIR": temp}
        Path(env["CODEX_HOME"]).mkdir(mode=0o700)
        observed_cli = None
        if cli is not None:
            server = await asyncio.create_subprocess_exec(
                str(cli), "app-server", "daemon", "bootstrap", "--remote-control",
                env=env, cwd=temp,
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            control = Path(env["CODEX_HOME"]) / "app-server-control/app-server-control.sock"
            for _ in range(100):
                if control.is_socket() or server.returncode is not None:
                    break
                await asyncio.sleep(.1)
            if not control.is_socket():
                await cleanup(server)
                print("::error::Official remote-control daemon did not create its control socket")
                return False, None
        child = await asyncio.create_subprocess_exec(
            str(binary), f"--user-data-dir={temp}/profile", env=env, cwd=temp,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        modes = set()
        try:
            desktop = psutil.Process(child.pid)
            for _ in range(60):
                await asyncio.sleep(1)
                if child.returncode is not None:
                    modes.add("desktop-exited")
                    break
                for proc in desktop.children():
                    try:
                        args = proc.cmdline()
                        if "app-server" in args and Path(proc.exe()).name.lower() == "codex":
                            print("::notice::Observed desktop CLI " + str(proc.exe()) + " args=" + " ".join(args[:12]))
                            path = Path(proc.exe()).resolve()
                            if path.is_relative_to(app.resolve()):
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
                    except psutil.Error:
                        pass
                if not desktop_paths(desktop):
                    continue
                for pid, _, owner, _ in discover():
                    if owner != child.pid or (cli is not None and pid != server.pid):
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
            print(f"::warning::Desktop {version} sharing NOT verified. Observed transports: {sorted(modes)}")
            return False, observed_cli
        finally:
            await cleanup(child)
            if cli is not None:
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
            sys.exit(1)
