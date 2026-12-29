"""测试只连接自己创建的临时服务。"""
import asyncio
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

import psutil

from app.services import mac_shared_server as shared


class SharedTests(unittest.IsolatedAsyncioTestCase):
    async def test_distinct_socket_rejected(self):
        desktop, server = Mock(), Mock()
        server.exe.return_value = "/test/codex"
        server.cmdline.return_value = ["codex", "app-server"]
        server.uids.return_value.effective = 123
        desktop.net_connections.return_value = [Mock(type=socket.SOCK_STREAM, raddr="/tmp/one")]
        server.net_connections.return_value = [Mock(type=socket.SOCK_STREAM, laddr="/tmp/two")]
        with patch.object(shared, "desktop_process", return_value=True), patch.object(os, "getuid", return_value=123, create=True):
            with self.assertRaisesRegex(RuntimeError, "未确认"):
                shared.shared_path(desktop, server)

    async def test_rpc_interleaving(self):
        ws = AsyncMock()
        rpc = shared.SharedRPC(ws)
        async def send(raw):
            req = json.loads(raw)
            if "id" in req:
                result = {"data": ["active"]} if req["method"] == "thread/loaded/list" else {}
                rpc.pending[req["id"]].set_result({"result": result})
        ws.send.side_effect = send
        await rpc.initialize()
        self.assertEqual(await rpc.loaded(), {"active"})
        self.assertFalse(rpc.pending)

    @unittest.skipUnless(sys.platform == "darwin" and os.environ.get("CSM_TEST_CODEX"), "在 macOS CI 使用官方 CLI")
    async def test_official_shared_socket(self):
        from websockets.asyncio.client import unix_connect

        with tempfile.TemporaryDirectory(dir="/tmp", prefix="csm-") as tmp:
            path = Path(tmp) / "test.sock"
            child = await asyncio.create_subprocess_exec(
                os.environ["CSM_TEST_CODEX"], "app-server", "--listen", f"unix://{path}",
                cwd=tmp, env=dict(os.environ, CODEX_HOME=tmp, HOME=tmp),
                stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL)
            try:
                for _ in range(200):
                    if path.is_socket() or child.returncode is not None:
                        break
                    await asyncio.sleep(.05)
                self.assertTrue(path.is_socket(), "官方 CLI 未创建测试套接字")
                server, desktop = psutil.Process(child.pid), psutil.Process()
                async with unix_connect(str(path)) as first:
                    rpc = shared.SharedRPC(first)
                    async with asyncio.TaskGroup() as tasks:
                        listener = tasks.create_task(rpc.receive())
                        await rpc.initialize()
                        reply = await rpc.call("thread/start", {"ephemeral": True, "cwd": tmp})
                        self.assertIn("result", reply)
                        tid = reply["result"]["thread"]["id"]
                        self.assertIn(tid, await rpc.loaded())
                        # 只替换测试客户端的应用名称，连接路径、权限和对端 PID 都由系统提供。
                        with patch.object(shared, "desktop_process", return_value=True):
                            second, _ = await shared.open_shared(desktop, server)
                        try:
                            other = shared.SharedRPC(second)
                            receiver = tasks.create_task(other.receive())
                            await other.initialize()
                            self.assertIn(tid, await other.loaded())
                            receiver.cancel()
                        finally:
                            await second.close()
                        listener.cancel()
                with patch.object(shared, "desktop_process", return_value=True):
                    with self.assertRaises(RuntimeError):
                        shared.shared_path(desktop, server)
            finally:
                if child.returncode is None:
                    child.terminate()
                    try:
                        await asyncio.wait_for(child.wait(), 5)
                    except TimeoutError:
                        child.kill()
                        await child.wait()
