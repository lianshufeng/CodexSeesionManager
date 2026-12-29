"""首次启动时在桌面端与官方 App Server 之间转换消息边界。"""
import asyncio
import json
import os
from pathlib import Path
import platform
import shlex
import signal
import socket
import sys
import tempfile


def bundled_cli(exe):
    contents = exe.parent.parent.resolve()
    resources = contents / "Resources"
    direct = resources / "codex-cli/CodexCLI.app/Contents/MacOS/codex"
    if not direct.is_file():
        direct = resources / "codex"
    candidates = [direct] if direct.is_file() else contents.rglob("*")
    matches = {p.resolve() for p in candidates if p.name.lower() == "codex" and p.is_file()
               and p.resolve().is_relative_to(contents) and p.resolve() != exe.resolve()
               and os.access(p, os.X_OK)}
    if len(matches) > 1:
        aliases = {"arm64": ("arm64", "aarch64"), "x86_64": ("x64", "x86_64")}
        arch = aliases.get(platform.machine().lower(), ())
        native = {p for p in matches if any(part.lower().split("-")[0] in arch
                                           for part in p.relative_to(contents).parts[:-1])}
        if len(native) == 1:
            return native.pop()
    if len(matches) != 1:
        raise RuntimeError(f"无法确定桌面应用自带的唯一 Codex CLI（候选数 {len(matches)}），请使用普通启动。")
    return matches.pop()


def shared_environment(exe, env):
    from app.services.mac_shared_server import desktop_process
    from app.utils.path_utils import data_root
    import psutil

    if any(desktop_process(p) for p in psutil.process_iter(["name"]) if p.info["name"] in ("Codex", "ChatGPT")):
        raise RuntimeError("桌面端已在运行。请先尝试连接已有共享服务，或自行退出桌面端后再启动。")
    cli = bundled_cli(exe)
    directory = data_root() / "shared-launch"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.is_symlink() or directory.stat().st_uid != os.getuid() or directory.stat().st_mode & 0o077:
        raise RuntimeError("共享启动目录必须为当前用户私有")
    with tempfile.TemporaryDirectory(dir=directory) as tmp:
        wrapper = launcher(Path(tmp), cli)
        os.replace(wrapper, directory / "codex")
    return dict(env, CODEX_CLI_PATH=str(directory / "codex"))


def launcher(directory, cli):
    command = [sys.executable]
    if not getattr(sys, "frozen", False):
        command.append(str(Path(__file__).resolve().parents[2] / "main.py"))
    command.extend(["--mac-shared-stdio", str(cli)])
    wrapper = directory / "codex"
    with wrapper.open("x", encoding="utf8", newline="\n") as stream:
        stream.write('#!/bin/sh\nexec ' + shlex.join(command) + ' "$@"\n')
    wrapper.chmod(0o700)
    return str(wrapper)


async def forward(reader, ws, output, on_initialized):
    initialization_id = None
    accepted = False
    initialized = False
    followup_id = None

    async def incoming():
        nonlocal initialization_id, initialized, followup_id
        while line := await reader.readline():
            message = {} if initialized else json.loads(line)
            if message.get("method") == "initialize":
                initialization_id = message.get("id")
            elif accepted and followup_id is None and message.get("method"):
                followup_id = message.get("id")
            await ws.send(line.decode("utf8").rstrip("\r\n"))
            if accepted and not initialized and message.get("method") == "initialized":
                on_initialized()
                initialized = True

    async def outgoing():
        nonlocal accepted, initialized
        async for frame in ws:
            message = json.loads(frame)
            if initialization_id is not None and message.get("id") == initialization_id and "result" in message:
                accepted = True
            data = json.dumps(message, ensure_ascii=False).encode() + b"\n"
            await asyncio.to_thread(output.write, data)
            await asyncio.to_thread(output.flush)
            # 部分客户端在握手后直接查询。只有第二次请求也成功往返才确认连接。
            if (not initialized and accepted and followup_id is not None
                    and message.get("id") == followup_id and "result" in message):
                on_initialized()
                initialized = True

    tasks = [asyncio.create_task(incoming()), asyncio.create_task(outgoing())]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def serve(args):
    from websockets.asyncio.client import unix_connect

    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    reader = asyncio.StreamReader(limit=64 << 20)
    transport, _ = await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin.buffer)
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="csm-server-") as tmp:
        path = Path(tmp) / "server.sock"
        child = await asyncio.create_subprocess_exec(
            *args, "--listen", f"unix://{path}", stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL)
        try:
            async with asyncio.timeout(15):
                while not path.is_socket():
                    if child.returncode is not None:
                        raise RuntimeError("官方服务未启动")
                    await asyncio.sleep(.05)
            async with unix_connect(str(path), max_size=64 << 20, close_timeout=1) as ws:
                if ws.transport.get_extra_info("socket").getsockopt(0, 0x002) != child.pid:
                    raise RuntimeError("官方服务身份不符")
                # 只绑定，不监听。进程退出时内核自动撤销这个握手证明。
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as proof:
                    def initialized():
                        proof.bind(str(path.with_suffix(".ready")))
                    await forward(reader, ws, sys.stdout.buffer, initialized)
        finally:
            transport.close()
            if child.returncode is None:
                child.terminate()
                try:
                    await asyncio.wait_for(child.wait(), 5)
                except TimeoutError:
                    child.kill()
                    await child.wait()


def stdio_command(args):
    # 桌面版本可能在子命令前传递全局配置，或显式要求标准输入输出。
    index = 1
    while index < len(args) and args[index] != "app-server":
        option = args[index]
        if option in ("-c", "--config", "--enable", "--disable", "--profile", "-p"):
            index += 2
        elif option.startswith(("--config=", "--enable=", "--disable=", "--profile=")):
            index += 1
        else:
            return None
    if index >= len(args):
        return None
    command = args[:index + 1]
    index += 1
    while index < len(args):
        arg = args[index]
        if arg in ("proxy", "generate-ts", "generate-json-schema", "--help", "--version"):
            return None
        if arg == "--listen":
            index += 1
            if index >= len(args) or args[index] != "stdio://":
                return None
        elif arg.startswith("--listen="):
            if arg != "--listen=stdio://":
                return None
        else:
            command.append(arg)
        index += 1
    return command


def run(args):
    os.environ.pop("CODEX_CLI_PATH", None)
    command = stdio_command(args)
    if os.environ.pop("CSM_TEST_DESKTOP_TRACE", None) == "1" and "app-server" in args:
        (Path.home() / ("launcher-stdio" if command else "launcher-passthrough")).touch(mode=0o600)
    if command is None:
        os.execv(args[0], args)
    asyncio.run(serve(command))
