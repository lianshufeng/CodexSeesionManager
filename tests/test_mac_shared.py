"""测试只连接自己创建的临时服务。"""
import asyncio
import json
import os
import secrets
from pathlib import Path
import socket
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

import psutil

from app.services import mac_shared_server as shared


async def respond_locally(reader, writer):
    try:
        headers = await reader.readuntil(b"\r\n\r\n")
        for line in headers.splitlines():
            if line.lower().startswith(b"content-length:"):
                await reader.readexactly(int(line.split(b":")[1]))
        body = b'data: {"type":"response.created","response":{"id":"test"}}\n\n' \
               b'data: {"type":"response.completed","response":{"id":"test","status":"completed","output":[]}}\n\n'
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n" + body)
        await writer.drain()
    finally:
        writer.close()


async def local_turn(rpc, tid):
    result = await rpc.call("turn/start", {"threadId": tid, "input": [{"type": "text", "text": "test"}]})
    if "error" in result:
        raise RuntimeError("本地测试轮次启动失败")
    async with asyncio.timeout(15):
        while True:
            event = await rpc.events.get()
            if event["method"] == "turn/completed" and event["params"]["threadId"] == tid:
                return event["params"]["turn"]


class SharedTests(unittest.IsolatedAsyncioTestCase):
    def test_adapter_failure_trace_is_private(self):
        from app.services import mac_stdio
        with tempfile.TemporaryDirectory() as tmp, patch.object(Path, "home", return_value=Path(tmp)), \
                patch.dict(os.environ, CSM_TEST_DESKTOP_TRACE="1"), \
                patch.object(mac_stdio, "serve", Mock(side_effect=OSError(22, "private"))):
            with self.assertRaises(OSError):
                mac_stdio.run(["codex", "app-server", "--config=private"])
            markers = [p.name for p in Path(tmp).iterdir()]
            self.assertIn("launcher-stdio", markers)
            self.assertTrue(any("errno22" in name for name in markers))
            self.assertNotIn("private", str(markers))
            self.assertNotIn("CSM_TEST_DESKTOP_TRACE", os.environ)

    def test_only_local_stdio_launch_is_adapted(self):
        from app.services.mac_stdio import stdio_command
        base = ["codex", "-c", "color=false", "--enable=test", "app-server"]
        for listen in ([], ["--stdio"], ["--listen", "stdio://"], ["--listen=stdio://"]):
            self.assertEqual(stdio_command(base + listen), base)
        for suffix in (["proxy"], ["--listen=unix://"], ["--listen", "ws://localhost:1234"], ["--help"]):
            self.assertIsNone(stdio_command(base + suffix))
        self.assertIsNone(stdio_command(["codex", "exec", "app-server"]))

    def test_desktop_startup_helpers_run_unmodified(self):
        from app.services import mac_stdio
        base = ["codex", "app-server", "--analytics-default-enabled"]
        for mode in ("--print-startup-config", "--startup-oauth", "--startup-sign-out", "daemon"):
            args = [*base, mode, "--startup-client-info", "{}"]
            with self.subTest(mode=mode), patch.object(os, "execv", side_effect=SystemExit) as execute, \
                    patch.dict(os.environ, CODEX_CLI_PATH="wrapper"), self.assertRaises(SystemExit):
                mac_stdio.run(args)
            execute.assert_called_once_with("codex", args)
        self.assertEqual(mac_stdio.stdio_command(base + ["--stdio"]), base)

    def test_source_adapter_checks_real_interpreter_and_entry(self):
        desktop, child = Mock(), Mock()
        desktop.net_connections.return_value = []
        helper = Mock()
        helper.cmdline.side_effect = psutil.AccessDenied(42)
        desktop.children.side_effect = lambda recursive=False: [helper, child] if recursive else [helper]
        child.uids.return_value.effective = 123
        child.exe.return_value = psutil.Process().exe()
        main = Path(__file__).resolve().parents[1] / "main.py"
        with tempfile.TemporaryDirectory() as tmp, patch.object(os, "getuid", return_value=123, create=True), \
                patch.object(sys, "executable", "/different/python-launcher"):
            path = Path(tmp).resolve() / "server.sock"
            bound = set()
            server = Mock()
            server.ppid.return_value = child.pid
            server.cmdline.return_value = ["codex", "app-server", "--listen", "unix:///" + path.as_posix().lstrip("/")]
            original = {str(path.with_suffix(".tmp"))}
            def paths(process, side):
                if process is server:
                    return original.copy()
                if process is not child:
                    return set()
                return original.copy() if side == "raddr" else bound
            self.enterContext(patch.object(shared, "connections", side_effect=paths))
            child.cmdline.return_value = ["python", str(main), "--mac-shared-stdio"]
            self.assertFalse(shared.desktop_paths(desktop))
            bound.add(str(path.with_suffix(".ready")))
            self.assertFalse(shared.desktop_paths(desktop))
            with patch.object(Path, "is_socket", lambda p: p in (path, path.with_suffix(".ready"))):
                self.assertEqual(shared.desktop_paths(desktop), {str(path)})
                self.assertEqual(shared.desktop_paths(desktop, server), {str(path)})
            with patch.object(Path, "is_socket", return_value=True):
                self.assertEqual(shared.desktop_paths(desktop, server), original)
                server.ppid.return_value = 999
                self.assertFalse(shared.desktop_paths(desktop, server))
            child.cmdline.return_value[1] = str(main.with_name("other.py"))
            self.assertFalse(shared.desktop_paths(desktop))

    def test_bundled_cli_requires_unique_executable(self):
        from app.services.mac_stdio import bundled_cli
        with tempfile.TemporaryDirectory() as tmp:
            contents = Path(tmp) / "Codex.app/Contents"
            desktop = contents / "MacOS/Codex"
            for arch in ("arm64", "x64"):
                cli = contents / "Resources" / arch / "codex"
                cli.parent.mkdir(parents=True)
                cli.touch(mode=0o700)
                if arch == "arm64":
                    self.assertEqual(bundled_cli(desktop), cli.resolve())
            with patch("platform.machine", return_value="x86_64"):
                self.assertEqual(bundled_cli(desktop), cli.resolve())
            with patch("platform.machine", return_value="arm64"):
                self.assertEqual(bundled_cli(desktop), (contents / "Resources/arm64/codex").resolve())
            with patch("platform.machine", return_value="unknown"), self.assertRaisesRegex(RuntimeError, "唯一"):
                bundled_cli(desktop)
            observed = contents / "Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex"
            observed.parent.mkdir(parents=True)
            observed.touch(mode=0o700)
            self.assertEqual(bundled_cli(desktop), observed.resolve())

    async def test_stdio_followup_without_notification(self):
        import io
        from app.services.mac_stdio import forward
        reader, ws, output, ready = asyncio.StreamReader(), AsyncMock(), io.BytesIO(), Mock()
        replies = asyncio.Queue()
        async def incoming():
            while True:
                yield await replies.get()
        ws.__aiter__.side_effect = incoming
        async with asyncio.timeout(5):
            task = asyncio.create_task(forward(reader, ws, output, ready))
            try:
                for key, method in enumerate(("initialize", "thread/loaded/list"), 1):
                    reader.feed_data(json.dumps({"method": method, "id": key}).encode() + b"\n")
                    while ws.send.await_count < key:
                        await asyncio.sleep(.01)
                    ready.assert_not_called()
                    await replies.put(json.dumps({"id": key, "result": {}}))
                    while len(output.getvalue().splitlines()) < key:
                        await asyncio.sleep(.01)
                while not ready.called:
                    await asyncio.sleep(.01)
                ready.assert_called_once()
            finally:
                reader.feed_eof()
                await task

    async def test_stdio_frames_and_shutdown(self):
        import io
        from app.services.mac_stdio import forward

        reader = asyncio.StreamReader()
        ws = AsyncMock()
        output = io.BytesIO()
        async def replies():
            yield '{\n"id":1,"result":"中文"\n}'
            await asyncio.Future()
        ws.__aiter__.side_effect = replies
        with tempfile.TemporaryDirectory() as tmp:
            ready = Path(tmp) / "ready"
            async with asyncio.timeout(5):
                stages = []
                task = asyncio.create_task(forward(reader, ws, output, ready.touch, stages.append))
                reader.feed_data(b'{"method":"initialize","id":1}\n')
                while not output.getvalue():
                    await asyncio.sleep(.01)
                self.assertFalse(ready.exists())
                self.assertEqual(len(output.getvalue().splitlines()), 1)
                self.assertEqual(json.loads(output.getvalue())["result"], "中文")
                reader.feed_data(b'{"method":"initialized"}\r\n')
                reader.feed_eof()
                await task
                self.assertTrue(ready.is_file())
                self.assertEqual(stages, ["initialize", "accepted", "stdin-eof"])
                self.assertEqual(ws.send.await_count, 2)
                ws.send.assert_awaited_with('{"method":"initialized"}')

    async def test_existing_desktop_prevents_second_start(self):
        from app.services.mac_stdio import shared_environment
        with patch.object(psutil, "process_iter", return_value=[Mock(info={"name": "Codex"})]), \
                patch.object(shared, "desktop_process", return_value=True):
            with self.assertRaisesRegex(RuntimeError, "已在运行"):
                shared_environment(Path("Codex"), {})

    @unittest.skipUnless(sys.platform == "darwin" and os.environ.get("CSM_TEST_CODEX"), "仅在 Mac 测试官方服务")
    async def test_stdio_official_launch_and_cleanup(self):
        from app.services.mac_stdio import launcher

        with tempfile.TemporaryDirectory(dir="/tmp", prefix="csm-") as tmp:
            if manager := os.environ.get("CSM_TEST_MANAGER"):
                self.enterContext(patch.object(sys, "executable", manager))
                self.enterContext(patch.object(sys, "frozen", True, create=True))
            wrapper = launcher(Path(tmp), Path(os.environ["CSM_TEST_CODEX"]))
            child = await asyncio.create_subprocess_exec(
                wrapper, "app-server", cwd=tmp, env=dict(os.environ, HOME=tmp, CODEX_HOME=tmp, GIT_ALLOW_PROTOCOL="file"),
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
            stage = "桌面握手"
            try:
                async with asyncio.timeout(25):
                    child.stdin.write(b'{"method":"initialize","id":1,"params":{"clientInfo":{"name":"fixture","version":"1"}}}\n')
                    reply = json.loads(await child.stdout.readline())
                    self.assertIn("result", reply)
                    child.stdin.write(b'{"method":"initialized"}\n')
                    await child.stdin.drain()
                    stage = "服务子进程"
                    desktop = psutil.Process()
                    adapter = psutil.Process(child.pid)
                    server, = adapter.children()
                    stage = "套接字匹配"
                    while not shared.desktop_paths(desktop, server):
                        if child.returncode is not None:
                            self.fail("适配器在桌面握手后提前退出")
                        paths = shared.connections(adapter, "raddr") & shared.connections(server, "laddr")
                        proofs = [Path(p) for p in shared.connections(adapter, "laddr") if Path(p).name == "server.ready"]
                        live = any(p.with_suffix(".sock").is_socket() for p in proofs)
                        expected = manager or desktop.exe()
                        same = Path(adapter.exe()).resolve() == Path(expected).resolve()
                        stage = (f"套接字匹配 common={len(paths)} ready={bool(proofs)} live={live} "
                                 f"exe={same} parent={server.ppid() == child.pid} adapter={child.pid in [p.pid for p in desktop.children()]}")
                        await asyncio.sleep(.1)
                    stage = "身份验证"
                    with patch.object(shared, "desktop_process", return_value=True):
                        ws, identity = await shared.open_shared(desktop, server)
                    stage = "第二客户端握手"
                    rpc = shared.SharedRPC(ws)
                    listener = asyncio.create_task(rpc.receive())
                    try:
                        await rpc.initialize()
                        self.assertEqual(await rpc.loaded(), set())
                    finally:
                        listener.cancel()
                        await asyncio.gather(listener, return_exceptions=True)
                        await ws.close()
                    stage = "退出清理"
                    child.stdin.close()
                    self.assertEqual(await child.wait(), 0)
                    self.assertFalse(Path(identity[0]).exists())
                    self.assertFalse(server.is_running())
            except Exception as exc:
                print(f"::error::Mac 共享启动 {stage} {type(exc).__name__}", flush=True)
                raise
            finally:
                if child.returncode is None:
                    child.terminate()
                    await asyncio.wait_for(child.wait(), 10)

    async def assert_live_bridge(self, server, desktop, rpc, tid):
        from amqtt.client import MQTTClient
        from app.services import mac_status_bridge as bridge
        from app.services.app_server_mqtt_service import AppServerMqttService, AppServerTarget, MqttSettings

        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        service = AppServerMqttService()
        service.target = AppServerTarget(server.pid, server.create_time(), desktop.pid, desktop.create_time())
        settings = MqttSettings(port=port, password=secrets.token_hex(20), host="127.0.0.1")
        client = MQTTClient(config={"auto_reconnect": False})
        with patch.object(shared, "desktop_process", return_value=True):
            task = asyncio.create_task(bridge.run(service, settings, service.target))
            try:
                async with asyncio.timeout(25):
                    while "已订阅 1/1" not in service.status:
                        if task.done():
                            task.result()
                        await asyncio.sleep(.1)
                    await client.connect(f"mqtt://admin:{settings.password}@127.0.0.1:{port}")
                    try:
                        topic = f"codex/{server.pid}/observed/output"
                        self.assertEqual(await client.subscribe([(topic, 1)]), [1])
                        turn = await local_turn(rpc, tid)
                        while True:
                            event = json.loads((await client.deliver_message()).data)
                            if event["method"] == "turn/completed":
                                self.assertEqual(event["params"]["threadId"], tid)
                                self.assertEqual(event["params"]["turn"]["id"], turn["id"])
                                break
                    finally:
                        await client.disconnect()
            finally:
                service.stop()
                await asyncio.wait_for(task, 6)
        self.assertFalse(service.attached)
        self.assertIn(tid, await rpc.loaded())

    async def test_reject_changed_peer_before_rpc(self):
        ws = AsyncMock()
        ws.transport = Mock()
        ws.transport.get_extra_info.return_value.getsockopt.return_value = 200
        with patch.object(shared, "shared_path", return_value=("/tmp/mock", 1, 2)), \
                patch("websockets.asyncio.client.unix_connect", AsyncMock(return_value=ws)):
            with self.assertRaisesRegex(RuntimeError, "拒绝连接"):
                await shared.open_shared(Mock(), Mock(pid=100))
        ws.send.assert_not_called()
        ws.close.assert_awaited_once()

    async def test_mqtt_status_and_detach(self):
        from amqtt.client import MQTTClient
        from app.services import mac_status_bridge as bridge
        from app.services.app_server_mqtt_service import AppServerMqttService, AppServerTarget, MqttSettings
        from app.services.mosquitto_broker import find_mosquitto

        if not find_mosquitto():
            self.skipTest("本机未配置隔离测试用 Mosquitto")
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        target = AppServerTarget(101, 1, 202, 2)
        service = AppServerMqttService()
        service.target = target
        settings = MqttSettings(port=port, password=secrets.token_hex(20), host="127.0.0.1")
        ws = AsyncMock()
        messages = asyncio.Queue()
        commands = []

        async def incoming():
            while True:
                yield await messages.get()

        async def send(raw):
            data = json.loads(raw)
            commands.append(data["method"])
            if "id" in data:
                result = {"data": ["test"], "thread": {"id": "test", "status": {"type": "active"}}}
                await messages.put(json.dumps({"id": data["id"], "result": result}))

        ws.__aiter__.side_effect = incoming
        ws.send.side_effect = send
        desktop, server = Mock(pid=202), Mock(pid=101)
        desktop.create_time.return_value, server.create_time.return_value = 2, 1
        client = MQTTClient(config={"auto_reconnect": False})
        with patch.object(bridge, "open_shared", AsyncMock(return_value=(ws, "identity"))), \
                patch.object(bridge, "shared_path", return_value="identity") as check, \
                patch.object(bridge, "psutil") as processes:
            processes.Process.side_effect = {101: server, 202: desktop}.__getitem__
            task = asyncio.create_task(bridge.run(service, settings, target))
            try:
                async with asyncio.timeout(15):
                    while "thread/resume" not in commands or not service.count:
                        if task.done():
                            task.result()
                        await asyncio.sleep(.05)
                    await client.connect(f"mqtt://admin:{settings.password}@127.0.0.1:{port}")
                    await client.subscribe([("codex/101/observed/output", 1), ("codex/101/reply/+", 1)])
                    await messages.put(json.dumps({"method": "turn/completed", "params": {
                        "threadId": "test", "turn": {"id": "1", "status": "completed", "items": ["private"]}}}))
                    event = await client.deliver_message()
                    self.assertIn(b"turn/completed", event.data)
                    self.assertNotIn(b"private", event.data)
                    for method in ("thread/read", "turn/start"):
                        await client.publish("codex/101/command", json.dumps({
                            "id": "test", "method": method, "params": {"threadId": "test"}}).encode(), qos=1)
                        reply = json.loads((await client.deliver_message()).data)
                        self.assertIn("result" if method == "thread/read" else "error", reply)
                    self.assertNotIn("turn/start", commands)
                    future = service.request("thread/goal/get", {"threadId": "test"})
                    self.assertIn("result", await asyncio.wrap_future(future))
                    await client.disconnect()
                    check.return_value = "changed"
                    with self.assertRaisesRegex(RuntimeError, "连接已变化"):
                        await task
                    self.assertFalse(service.attached)
                    ws.close.assert_awaited_once()
            finally:
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_distinct_socket_rejected(self):
        desktop, server = Mock(), Mock()
        desktop.children.return_value = []
        server.exe.return_value = "/test/codex"
        server.cmdline.return_value = ["codex", "app-server"]
        server.uids.return_value.effective = 123
        desktop.net_connections.return_value = [Mock(type=socket.SOCK_STREAM, raddr="/tmp/one")]
        server.net_connections.return_value = [Mock(type=socket.SOCK_STREAM, laddr="/tmp/two")]
        with patch.object(shared, "desktop_process", return_value=True), patch.object(os, "getuid", return_value=123, create=True):
            with self.assertRaisesRegex(RuntimeError, "未确认"):
                shared.shared_path(desktop, server)

    async def test_only_official_proxy_child_counts(self):
        desktop, proxy, unrelated = Mock(), Mock(), Mock()
        desktop.net_connections.return_value = []
        desktop.children.return_value = [proxy, unrelated]
        for child in (proxy, unrelated):
            child.exe.return_value = "/test/codex"
            child.ppid.return_value = desktop.pid
            child.uids.return_value.effective = 123
        proxy.cmdline.return_value = ["codex", "app-server", "proxy"]
        proxy.net_connections.return_value = [Mock(type=socket.SOCK_STREAM, raddr="/tmp/verified")]
        unrelated.cmdline.return_value = ["codex", "app-server"]
        with patch.object(os, "getuid", return_value=123, create=True):
            self.assertEqual(shared.desktop_paths(desktop), {str(Path("/tmp/verified").resolve())})
            proxy.ppid.return_value = 999
            self.assertFalse(shared.desktop_paths(desktop))
        unrelated.net_connections.assert_not_called()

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
            http = await asyncio.start_server(respond_locally, "127.0.0.1", 0)
            self.addAsyncCleanup(http.wait_closed)
            self.addCleanup(http.close)
            port = http.sockets[0].getsockname()[1]
            (Path(tmp) / "config.toml").write_text(
                'model_provider = "fixture"\nmodel = "gpt-5"\n[model_providers.fixture]\n'
                f'name = "fixture"\nbase_url = "http://127.0.0.1:{port}/v1"\nwire_api = "responses"\n',
                encoding="utf8")
            child = await asyncio.create_subprocess_exec(
                os.environ["CSM_TEST_CODEX"], "app-server", "--listen", f"unix://{path}",
                cwd=tmp, env=dict(os.environ, CODEX_HOME=tmp, HOME=tmp, GIT_ALLOW_PROTOCOL="file"),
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
                        reply = await rpc.call("thread/start", {"ephemeral": False, "cwd": tmp})
                        self.assertIn("result", reply)
                        tid = reply["result"]["thread"]["id"]
                        self.assertIn(tid, await rpc.loaded())
                        # 官方服务在第一轮才创建会话记录。请求仅发给上面的回环测试服务。
                        self.assertEqual((await local_turn(rpc, tid))["status"], "completed")
                        # 只替换测试客户端的应用名称，连接路径、权限和对端 PID 都由系统提供。
                        with patch.object(shared, "desktop_process", return_value=True):
                            second, _ = await shared.open_shared(desktop, server)
                        try:
                            other = shared.SharedRPC(second)
                            receiver = tasks.create_task(other.receive())
                            await other.initialize()
                            self.assertIn(tid, await other.loaded())
                            result = {}
                            for _ in range(5):
                                result = await other.call("thread/resume", {"threadId": tid, "excludeTurns": True})
                                if "no rollout found" not in str(result.get("error", {}).get("message", "")):
                                    break
                                await asyncio.sleep(1)
                            if "error" in result:
                                print("::error::thread/resume " + str(result["error"].get("message"))[:200])
                            self.assertEqual(result.get("result", {}).get("thread", {}).get("id"), tid,
                                             "第二个客户端无法订阅已加载的会话")
                            self.assertIn(tid, await rpc.loaded())
                            turn = await local_turn(rpc, tid)
                            async with asyncio.timeout(10):
                                while True:
                                    event = await other.events.get()
                                    if event["method"] == "turn/completed":
                                        self.assertEqual(event["params"]["threadId"], tid)
                                        self.assertEqual(event["params"]["turn"]["id"], turn["id"])
                                        break
                            receiver.cancel()
                            await asyncio.gather(receiver, return_exceptions=True)
                        finally:
                            await second.close()
                        await self.assert_live_bridge(server, desktop, rpc, tid)
                        listener.cancel()
                        await asyncio.gather(listener, return_exceptions=True)
                with patch.object(shared, "desktop_process", return_value=True):
                    with self.assertRaises(RuntimeError):
                        shared.shared_path(desktop, server)
            except ExceptionGroup as group:
                for error in group.exceptions:
                    print("::error::共享连接测试 " + type(error).__name__ + " " + str(error)[:240])
                raise
            finally:
                if child.returncode is None:
                    child.terminate()
                    try:
                        await asyncio.wait_for(child.wait(), 5)
                    except TimeoutError:
                        child.kill()
                        await child.wait()
