"""只连接桌面端已经使用的本机 App Server，不启动或切换服务。"""
import asyncio
import json
import os
from pathlib import Path
import socket
import stat
import sys
import uuid

import psutil


def desktop_process(process):
    try:
        path = Path(process.exe())
        return (path.parts[-4:] in {("Codex.app", "Contents", "MacOS", "Codex"),
                                   ("ChatGPT.app", "Contents", "MacOS", "ChatGPT")}
                and process.uids().effective == os.getuid())
    except (psutil.Error, OSError):
        return False


def connections(process, side):
    paths = set()
    for conn in process.net_connections(kind="unix"):
        value = getattr(conn, side)
        if conn.type == socket.SOCK_STREAM and isinstance(value, str) and value.startswith("/"):
            paths.add(str(Path(value).resolve()))
    return paths


def desktop_paths(desktop, server=None):
    paths = connections(desktop, "raddr")
    adapted = set()
    # 桌面端可能通过辅助进程启动适配器。普通 CLI 代理仍须由桌面端直接启动。
    for child in desktop.children(recursive=True):
        try:
            args = child.cmdline()
            if "--mac-shared-stdio" in args and child.uids().effective == os.getuid():
                # macOS 的 Python 启动器和实际运行的解释器可以位于不同路径。
                if getattr(sys, "frozen", False):
                    expected = sys.executable
                else:
                    expected = psutil.Process().exe()
                    main = Path(__file__).resolve().parents[2] / "main.py"
                    if len(args) < 3 or args[2] != "--mac-shared-stdio" or Path(args[1]).resolve() != main:
                        continue
                if Path(child.exe()).resolve() != Path(expected).resolve():
                    continue
                # 使用双方实际持有的通道，连接后仍须校验内核返回的服务 PID。
                peers = connections(child, "raddr")
                if server is not None:
                    peers.intersection_update(connections(server, "laddr"))
                    if server.ppid() != child.pid or len(peers) != 1:
                        continue
                proofs = connections(child, "laddr")
                for proof in proofs:
                    if not peers or Path(proof).name != "server.ready":
                        continue
                    # 监听地址可能已被原子改名，只有仍存在的套接字才能用于重连。
                    live = {p for p in peers if Path(p).is_socket()}
                    if live:
                        adapted.update(live)
                    else:
                        published = Path(proof).with_suffix(".sock")
                        if published.is_socket():
                            adapted.add(str(published))
                continue
            if (child.ppid() == desktop.pid and Path(child.exe()).name.lower() == "codex"
                    and child.uids().effective == os.getuid()
                    and any(args[i:i + 2] == ["app-server", "proxy"] for i in range(1, len(args)))):
                paths.update(connections(child, "raddr"))
        except (psutil.Error, OSError):
            continue
    if server is not None:
        paths.intersection_update(connections(server, "laddr"))
    return paths | adapted


def shared_path(desktop, server):
    if not desktop.is_running() or not server.is_running() or not desktop_process(desktop):
        raise RuntimeError("桌面客户端或服务已退出，请重新选择")
    if (server.uids().effective != os.getuid() or Path(server.exe()).name.lower() != "codex"
            or "app-server" not in server.cmdline()[1:]):
        raise RuntimeError("目标不是当前用户的 Codex App Server")
    paths = desktop_paths(desktop, server)
    if len(paths) != 1:
        raise RuntimeError("未确认桌面端与目标服务共享唯一的 Unix Socket，已停止连接")
    path = paths.pop()
    info = os.stat(path, follow_symlinks=False)
    if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise RuntimeError("共享套接字必须为当前用户私有")
    return path, info.st_dev, info.st_ino


def discover():
    desktops, servers = [], []
    for proc in psutil.process_iter(["name"]):
        try:
            if proc.info["name"] in ("Codex", "ChatGPT") and desktop_process(proc):
                desktops.append(proc)
            elif proc.info["name"] == "codex" and "app-server" in proc.cmdline()[1:]:
                servers.append(proc)
        except (psutil.Error, OSError):
            continue
    for server in servers:
        for desktop in desktops:
            try:
                shared_path(desktop, server)
                yield server.pid, server.create_time(), desktop.pid, desktop.create_time()
                break
            except (psutil.Error, OSError, RuntimeError):
                continue


async def open_shared(desktop, server):
    from websockets.asyncio.client import unix_connect

    identity = await asyncio.to_thread(shared_path, desktop, server)
    ws = await unix_connect(identity[0], open_timeout=4, close_timeout=1, max_size=16 << 20)
    try:
        # Darwin 的 SOL_LOCAL / LOCAL_PEERPID，由内核返回对端身份。
        peer = ws.transport.get_extra_info("socket").getsockopt(0, 0x002)
        if peer != server.pid or identity != await asyncio.to_thread(shared_path, desktop, server):
            raise RuntimeError("服务进程或套接字已变化，拒绝连接")
        return ws, identity
    except BaseException:
        await ws.close()
        raise


class SharedRPC:
    def __init__(self, ws):
        self.ws = ws
        self.pending = {}
        self.events = asyncio.Queue(maxsize=1024)

    async def receive(self):
        try:
            async for raw in self.ws:
                msg = json.loads(raw)
                if not isinstance(msg, dict):
                    raise RuntimeError("App Server 响应格式错误")
                if "method" in msg:
                    if "id" not in msg:
                        self.events.put_nowait(msg)
                elif (future := self.pending.pop(msg.get("id"), None)) and not future.done():
                    future.set_result(msg)
        finally:
            for future in self.pending.values():
                if not future.done():
                    future.set_exception(ConnectionError("共享连接已关闭"))
            self.pending.clear()
        raise ConnectionError("共享连接已关闭")

    async def call(self, method, params):
        key = uuid.uuid4().hex
        future = self.pending[key] = asyncio.get_running_loop().create_future()
        try:
            async with asyncio.timeout(10):
                await self.ws.send(json.dumps({"id": key, "method": method, "params": params}))
                return await future
        finally:
            self.pending.pop(key, None)

    async def initialize(self):
        from app.version import APP_VERSION
        result = await self.call("initialize", {
            "clientInfo": {"name": "codex_session_manager", "title": "CodexSeesionManager", "version": APP_VERSION},
            "capabilities": {"experimentalApi": True},
        })
        if "result" not in result:
            raise RuntimeError("官方 App Server 初始化失败")
        await self.ws.send(json.dumps({"method": "initialized"}))

    async def loaded(self):
        ids, cursor = set(), None
        for _ in range(100):
            response = await self.call("thread/loaded/list", {"cursor": cursor, "limit": 100})
            result = response.get("result", {})
            if not isinstance(result.get("data"), list):
                raise RuntimeError("服务不支持查询内存会话")
            ids.update(result["data"])
            cursor = result.get("nextCursor")
            if not cursor:
                return ids
        raise RuntimeError("内存会话列表分页异常")
