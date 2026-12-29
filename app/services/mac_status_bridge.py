"""已验证的桌面共享连接。MQTT 只公开状态，本地恢复请求走独立队列。"""
import asyncio
from contextlib import suppress
import json
from pathlib import Path
import queue
import tempfile
from urllib.parse import quote
import uuid

import psutil

from app.services.mac_shared_server import SharedRPC, open_shared, shared_path
from app.services.mosquitto_broker import MosquittoBroker


def status_event(message):
    method, params = message.get("method"), message.get("params")
    if not isinstance(params, dict) or not isinstance(params.get("threadId"), str):
        return None
    data = {"threadId": params["threadId"]}
    if method == "thread/status/changed":
        data["status"] = {"type": params["status"]["type"]}
    elif method in ("turn/started", "turn/completed"):
        turn = params["turn"]
        data["turn"] = {key: turn[key] for key in ("id", "status") if key in turn}
    elif method == "thread/tokenUsage/updated":
        usage = params.get("tokenUsage", {})
        data["tokenUsage"] = {key: {k: v for k, v in usage[key].items() if type(v) is int}
                              for key in ("total", "last") if isinstance(usage.get(key), dict)}
    elif method != "thread/closed":
        return None
    return {"method": method, "params": data}


class StatusBridge:
    def __init__(self, service, rpc, client, check):
        self.service, self.rpc, self.client, self.check = service, rpc, client, check
        self.pid = service.target.pid
        self.run_id = uuid.uuid4().hex
        self.states = {}
        self.subscribed = set()
        self.failed = set()

    async def send(self, topic, data, retain=False):
        async with asyncio.timeout(4):
            await self.client.publish(f"codex/{self.pid}/{topic}", json.dumps(data).encode(),
                                      qos=int(retain or topic.startswith("reply/")), retain=retain)

    async def announce(self, ready):
        info = {"pid": self.pid, "attached": ready, "writerReady": False, "runId": self.run_id}
        await self.send("status", dict(info, protocolVersion=1, methods=["thread/loaded/list", "thread/read"],
                                       desktopPid=self.service.target.desktop_pid), True)
        await asyncio.wait_for(self.client.publish("codex/status", json.dumps(info).encode(),
                                                   qos=1, retain=True), 4)

    async def observe(self, message):
        self.service._record_protocol_event(message)
        event = status_event(message)
        if not event:
            return
        params = event["params"]
        tid = params["threadId"]
        if event["method"] == "thread/status/changed":
            self.states[tid] = params["status"]
        if event["method"] == "thread/closed" or params.get("status", {}).get("type") == "notLoaded":
            self.states.pop(tid, None)
            self.subscribed.discard(tid)
        await self.send("observed/output", event)
        self.service.count += 1

    async def events(self):
        while True:
            await self.observe(await self.rpc.events.get())

    async def sync(self):
        while True:
            loaded = await self.rpc.loaded()
            self.failed.intersection_update(loaded)
            self.subscribed.intersection_update(loaded)
            for tid in self.states.keys() - loaded:
                await self.observe({"method": "thread/closed", "params": {"threadId": tid}})
            for tid in loaded - self.subscribed:
                await self.check()
                if tid not in self.states:
                    snapshot = await self.rpc.call("thread/read", {"threadId": tid, "includeTurns": False})
                    current = snapshot.get("result", {}).get("thread", {})
                    if current.get("id") == tid and current.get("status", {}).get("type"):
                        await self.observe({"method": "thread/status/changed",
                                            "params": {"threadId": tid, "status": current["status"]}})
                # 仅订阅当前实例已经加载的会话，不扫描历史记录或创建新会话。
                reply = {}
                for _ in range(5):
                    reply = await self.rpc.call("thread/resume", {"threadId": tid, "excludeTurns": True})
                    if "no rollout found" not in str(reply.get("error", {}).get("message", "")):
                        break
                    await asyncio.sleep(1)
                thread = reply.get("result", {}).get("thread", {})
                if thread.get("id") != tid:
                    if tid not in self.failed:
                        self.failed.add(tid)
                        reason = str(reply.get("error", {}).get("message", ""))
                        waiting = "no rollout found" in reason
                        self.service._record("等待首轮会话记录" if waiting else "会话订阅失败", "稍后重试", tid)
                    continue
                self.failed.discard(tid)
                self.subscribed.add(tid)
                if tid not in self.states and thread.get("status", {}).get("type"):
                    await self.observe({"method": "thread/status/changed",
                                        "params": {"threadId": tid, "status": thread["status"]}})
            self.service.status = f"已共享 · 已订阅 {len(self.subscribed)}/{len(loaded)}"
            await asyncio.sleep(2)

    async def commands(self):
        while True:
            message = await self.client.deliver_message()
            packet = message.publish_packet
            if not packet or packet.retain_flag or len(packet.payload.data) > 4096:
                continue
            try:
                cmd = json.loads(packet.payload.data)
            except (ValueError, RecursionError):
                continue
            if not isinstance(cmd, dict) or type(cmd.get("id")) not in (int, str):
                continue
            key, params = cmd["id"], cmd.get("params", {})
            if not 1 <= len(str(key)) <= 128 or not isinstance(params, dict):
                continue
            result = {"id": key}
            tid = params.get("threadId")
            if cmd.get("method") == "thread/loaded/list":
                result["result"] = {"data": sorted(self.states), "nextCursor": None}
            elif cmd.get("method") == "thread/read" and isinstance(tid, str) and tid in self.states:
                result["result"] = {"thread": {"id": tid, "status": self.states[tid]}}
            else:
                result["error"] = "仅支持查询已加载会话的状态"
            await self.send("reply/" + quote(str(key), safe=""), result)

    async def local_requests(self):
        while True:
            try:
                method, params, guard, future = self.service._local_requests.get_nowait()
            except queue.Empty:
                await asyncio.sleep(.1)
                continue
            if future.cancelled():
                continue
            reply = {"error": {"message": "共享会话已变化，取消请求"}}
            try:
                await self.check()
                if (method in {"thread/goal/get", "thread/goal/set", "thread/turns/list", "turn/start", "turn/interrupt"}
                        and params.get("threadId") in self.subscribed and not self.service._stop.is_set()
                        and (guard is None or guard())):
                    reply = {"error": {"message": "共享连接中断"}, "deliveryUnknown": True}
                    reply = await self.rpc.call(method, params)
            finally:
                if not future.done():
                    future.set_result(reply)


async def run(service, settings, target):
    from amqtt.client import MQTTClient

    desktop, server = psutil.Process(target.desktop_pid), psutil.Process(target.pid)
    if desktop.create_time() != target.desktop_created or server.create_time() != target.created:
        raise RuntimeError("进程已变化，请刷新后重新选择")
    ws, identity = await open_shared(desktop, server)

    async def check():
        if await asyncio.to_thread(shared_path, desktop, server) != identity:
            raise RuntimeError("桌面端的共享连接已变化")

    rpc = SharedRPC(ws)
    tasks = [asyncio.create_task(rpc.receive())]
    try:
        await rpc.initialize()
        await rpc.loaded()
        await check()
        with tempfile.TemporaryDirectory(prefix="csm-mqtt-") as temp:
            broker = MosquittoBroker(Path(temp), settings.port, settings.username, settings.password, settings.host)
            client = MQTTClient(config={"auto_reconnect": False})
            bridge = StatusBridge(service, rpc, client, check)
            try:
                await broker.start()
                service.broker_running = True
                host = "127.0.0.1" if settings.host == "0.0.0.0" else settings.host
                auth = quote(settings.username, safe="") + ":" + quote(settings.password, safe="")
                async with asyncio.timeout(6):
                    await client.connect(f"mqtt://{auth}@{host}:{settings.port}")
                    if await client.subscribe([(f"codex/{target.pid}/command", 1)]) != [1]:
                        raise RuntimeError("MQTT 状态查询订阅失败")
                await check()
                service.attached = service.writer_ready = True
                service.status = "已共享"
                service._record(service.status, f"桌面 {desktop.pid} → App Server {server.pid}")
                await bridge.announce(True)
                tasks.extend(asyncio.create_task(fn()) for fn in
                             (bridge.events, bridge.sync, bridge.commands, bridge.local_requests))
                while not service._stop.is_set():
                    done, _ = await asyncio.wait(tasks, timeout=1, return_when=asyncio.FIRST_COMPLETED)
                    for task in done:
                        task.result()
                        raise ConnectionError("共享服务已断开")
                    await check()
                    if not broker.running:
                        raise ConnectionError("MQTT 服务已退出")
            finally:
                if service.attached and not service._stop.is_set():
                    service.status = "已断开"
                service.writer_ready = service.attached = False
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                with suppress(Exception):
                    await asyncio.wait_for(bridge.announce(False), 1)
                with suppress(Exception):
                    await asyncio.wait_for(client.disconnect(), 1)
                await broker.shutdown()
    finally:
        tasks[0].cancel()
        await asyncio.gather(tasks[0], return_exceptions=True)
        await ws.close()
