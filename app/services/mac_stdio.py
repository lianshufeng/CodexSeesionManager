"""首次启动时在桌面端与官方 App Server 之间转换消息边界。"""
import asyncio
import json
import os
from pathlib import Path
import shlex
import signal
import sys
import tempfile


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


async def forward(reader, ws, output, ready):
    async def incoming():
        while line := await reader.readline():
            await ws.send(line.decode("utf8").rstrip("\r\n"))
            if not ready.exists() and json.loads(line).get("method") == "initialized":
                ready.touch(mode=0o600)

    async def outgoing():
        async for frame in ws:
            data = json.dumps(json.loads(frame), ensure_ascii=False).encode() + b"\n"
            await asyncio.to_thread(output.write, data)
            await asyncio.to_thread(output.flush)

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
                await forward(reader, ws, sys.stdout.buffer, path.with_suffix(".ready"))
        finally:
            transport.close()
            if child.returncode is None:
                child.terminate()
                try:
                    await asyncio.wait_for(child.wait(), 5)
                except TimeoutError:
                    child.kill()
                    await child.wait()


def run(args):
    os.environ.pop("CODEX_CLI_PATH", None)
    if args[1:2] != ["app-server"] or any(arg.split("=")[0] in {"--listen", "proxy", "generate-ts",
                                                               "generate-json-schema", "--help", "--version"}
                                         for arg in args[2:]):
        os.execv(args[0], args)
    asyncio.run(serve(args))
