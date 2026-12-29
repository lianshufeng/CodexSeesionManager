from __future__ import annotations

import asyncio
import ctypes
import json
import logging
import os
import socket
import sys
import time
from collections import OrderedDict, deque
from email.utils import parsedate_to_datetime
from hashlib import sha256
from math import ceil
from pathlib import Path
from threading import Event, Lock, Thread
from uuid import UUID

from mitmproxy import ctx, http
from mitmproxy.net.http import status_codes
from mitmproxy.proxy import events
from mitmproxy.proxy.layers.http import HttpLayer, RequestProtocolError, ResponseHeaders, ResponseProtocolError
from mitmproxy.proxy.layers.http._hooks import HttpRequestHook
try:
    from app.models import (CredentialType, ProxyControlMessage, FIRST_TEXT_TIMEOUT_SECONDS,
                            RESPONSE_PROGRESS_TIMEOUT_MIN_SECONDS, RESPONSE_PROGRESS_TIMEOUT_MAX_SECONDS,
                            RESPONSE_PROGRESS_TIMEOUT_SECONDS, PROXY_ACK_OK, PROXY_ACK_YES,
                            QUOTA_WARMUP_ORIGINATOR)
except ModuleNotFoundError as exc:
    if exc.name != "app":
        raise
    from models import (CredentialType, ProxyControlMessage, FIRST_TEXT_TIMEOUT_SECONDS,
                        RESPONSE_PROGRESS_TIMEOUT_MIN_SECONDS, RESPONSE_PROGRESS_TIMEOUT_MAX_SECONDS,
                        RESPONSE_PROGRESS_TIMEOUT_SECONDS, PROXY_ACK_OK, PROXY_ACK_YES,
                        QUOTA_WARMUP_ORIGINATOR)
try:
    from app.services.response_token_speed_service import ResponseTokenSpeedService
    from app.services.rate_limit_detector import is_model_capacity_error, is_rate_limit
    from app.services.response_activity_tracker import RESPONSE_TERMINAL_EVENTS
except ModuleNotFoundError as exc:
    if exc.name != "app":
        raise
    from response_token_speed_service import ResponseTokenSpeedService
    from rate_limit_detector import is_model_capacity_error, is_rate_limit
    from response_activity_tracker import RESPONSE_TERMINAL_EVENTS


_RESELECT_EVENT = ProxyControlMessage.RESELECT
_IDLE_TIMEOUT_EVENT = ProxyControlMessage.IDLE_TIMEOUT
_MIB_TCP_STATE_DELETE_TCB = 12
_CODEX_RESPONSES_LITE_HEADER = "x-openai-internal-codex-responses-lite"
_CODEX_TURN_METADATA_HEADER = "x-codex-turn-metadata"
_SELECTED_AUTH_METADATA_KEY = "codex_session_selected_auth_token"
_RESPONSE_PROGRESS_EVENTS = frozenset({
    "response.created", "response.in_progress", "response.output_item.added",
    "response.content_part.added", "response.output_text.delta",
})


class _MibTcpRow(ctypes.Structure):
    _fields_ = [
        ("dwState", ctypes.c_ulong),
        ("dwLocalAddr", ctypes.c_ulong),
        ("dwLocalPort", ctypes.c_ulong),
        ("dwRemoteAddr", ctypes.c_ulong),
        ("dwRemotePort", ctypes.c_ulong),
    ]


class _PingPongLogHandler(logging.Handler):
    def __init__(self, addon: "ProxyLoggerAddon") -> None:
        super().__init__(level=logging.INFO)
        self._addon = addon

    def emit(self, record: logging.LogRecord) -> None:
        try:
            message = record.getMessage()
        except Exception:
            return
        if "Received WebSocket ping from" not in message and "Received WebSocket pong from" not in message:
            return
        self._addon.handle_ping_pong_log()


def _log(message: str) -> None:
    print(f"[ProxyFlow] {message}", flush=True)


class ProgressFailover:
    def __init__(self, started_at: float) -> None:
        self.started_at = started_at
        self.failed: set[str] = set()
        self.backup: tuple[str, str] | None = None
        self.switches = 0


class FirstTextSample:
    def __init__(self, request_id: str, started_at: float, token: str = "") -> None:
        self.request_id = request_id
        self.started_at = started_at
        self.token = token
        self.progress_group = None
        self.progress_timeout = RESPONSE_PROGRESS_TIMEOUT_SECONDS
        self.turn_ids = ()
        self.output_reported = False
        self.created: float | None = None
        self.timeout_phase = ""
        self.timer: asyncio.TimerHandle | None = None
        self.expired = False
        self.late_delay: float | None = None


class WebSocketResponse:
    def __init__(self, key, request):
        self.key = key
        self.generates = request.get("generate") is not False
        self.lane = request.get("stream_id")
        self.response_id = ""
        self.interrupted = False
        metadata = request.get("client_metadata")
        self.turn_metadata = metadata.get(_CODEX_TURN_METADATA_HEADER) if isinstance(metadata, dict) else None


class AbortFirstTextStream(events.MessageInjected[None]):
    pass


class FirstTextHttpLayer(HttpLayer):
    def event_to_child(self, child, event):
        if isinstance(event, ResponseHeaders) and self.streams.get(event.stream_id) is child:
            child.flow.metadata["first_text_http2_cancellable"] = True
        for command in super().event_to_child(child, event):
            if isinstance(command, HttpRequestHook) and command.flow.client_conn is self.context.client:
                command.flow.metadata["first_text_http2_cancellable"] = True
            yield command

    def _handle_event(self, event):
        if not isinstance(event, AbortFirstTextStream):
            yield from super()._handle_event(event)
            return
        # 在 mitmproxy 11 的 HTTP/2 层按 flow 定位流，让各端只取消对应的 stream。
        stream = next((stream for stream in self.streams.values() if getattr(stream, "flow", None) is event.flow), None)
        if stream is None or not event.flow.live:
            return
        code = status_codes.CLIENT_CLOSED_REQUEST
        yield from self.event_to_child(stream, RequestProtocolError(stream.stream_id, "首字超时", code))
        client = self.connections[self.context.client]
        yield from self.event_to_child(
            client, ResponseProtocolError(stream.stream_id, "首字超时", status_codes.NO_RESPONSE),
        )


class ProxyLoggerAddon:
    def __init__(self) -> None:
        self._idle_lock = Lock()
        self._flow_lock = Lock()
        self._last_activity = time.monotonic()
        self._reselect_sent = False
        self._idle_kill_sent = False
        self._stop_event = Event()
        self._watcher: Thread | None = None
        self._idle_watcher: Thread | None = None
        self._log_handler: _PingPongLogHandler | None = None
        self._websocket_logger: logging.Logger | None = None
        self._websocket_logger_level: int | None = None
        self._upload_bytes = 0
        self._download_bytes = 0
        self._live_flows: dict[str, object] = {}
        self._last_relay_model_rewrite_log = ""
        source = Path(__file__).resolve()
        root = source.parents[2] if source.parent.name == "services" else source.parent
        ledger_path = os.environ.get("CODEX_TOKEN_LEDGER_PATH") or root / "data" / "token_statistics_outbox.sqlite3"
        self._rate_limit_flows = {}
        self._rate_limit_lock = Lock()
        self._first_text_loop: asyncio.AbstractEventLoop | None = None
        self._first_text_samples: dict[tuple[str, str], FirstTextSample] = {}
        self._progress_history: OrderedDict[tuple, deque[tuple[float, float]]] = OrderedDict()
        self._progress_switches: OrderedDict[tuple, ProgressFailover] = OrderedDict()
        self._progress_switch_pending: set[tuple] = set()
        self._first_text_timeout_enabled = False
        self._first_text_disabled_at = 0.0
        self._manual_auth = False
        self._manual_auth_blocked = False
        self._disabled_token_digests = set()
        self._disabled_account_ids = set()
        self._round_robin_accounts = None
        self._round_robin_cursor = ""
        self._round_robin_turns = OrderedDict()
        self._round_robin_recovery = {}
        self._round_robin_consumed = {}
        self._token_speed = ResponseTokenSpeedService(self._report_token_speed, ledger_path, self._observe_error_payload)

    def load(self, loader) -> None:
        _log("日志插件已加载")
        self._token_speed.start()
        self._log_handler = _PingPongLogHandler(self)
        # WebSocket ping/pong 的实际日志由 proxy.server 输出。
        self._websocket_logger = logging.getLogger("mitmproxy.proxy.server")
        self._websocket_logger_level = self._websocket_logger.level
        if self._websocket_logger.getEffectiveLevel() > logging.INFO:
            self._websocket_logger.setLevel(logging.INFO)
        self._websocket_logger.addHandler(self._log_handler)
        self._idle_watcher = Thread(target=self._watch_idle_reselect, daemon=True)
        self._idle_watcher.start()
        self._watcher = Thread(target=self._watch_idle_timeout, daemon=True)
        self._watcher.start()
        self._manual_kill_watcher = Thread(target=self._watch_manual_kill, daemon=True)
        self._manual_kill_watcher.start()

    def running(self) -> None:
        self._first_text_loop = asyncio.get_running_loop()
        _log("代理运行中")

    def next_layer(self, nextlayer) -> None:
        if nextlayer.context.client.alpn != b"h2":
            return
        if nextlayer.layer is None:
            ctx.master.addons.get("nextlayer").next_layer(nextlayer)
        layer = nextlayer.layer
        if type(layer) is HttpLayer:
            nextlayer.context.layers.remove(layer)
            nextlayer.layer = FirstTextHttpLayer(nextlayer.context, layer.mode)

    def _mark_activity(self) -> None:
        with self._idle_lock:
            self._last_activity = time.monotonic()
            self._reselect_sent = False
            self._idle_kill_sent = False

    def _track_flow(self, flow) -> None:
        flow_id = getattr(flow, "id", "")
        if not flow_id:
            return
        with self._flow_lock:
            self._live_flows[flow_id] = flow

    def _cleanup_flows(self) -> None:
        with self._flow_lock:
            self._live_flows = {
                flow_id: flow
                for flow_id, flow in self._live_flows.items()
                if getattr(flow, "live", False)
            }

    def _kill_active_flows(self) -> int:
        killed, _tracked, _reset = self._kill_active_flows_with_stats()
        return killed

    def _kill_active_flows_with_stats(self) -> tuple[int, int, int]:
        self._cleanup_flows()
        with self._flow_lock:
            flows = list(self._live_flows.values())
        killed = 0
        reset = 0
        for flow in flows:
            if self._reset_flow_tcp_connection(flow):
                reset += 1
                killed += 1
        self._cleanup_flows()
        _log(f"断开代理连接检查: tracked={len(flows)} reset={reset} killed={killed}")
        return killed, len(flows), reset

    def _reset_flow_tcp_connection(self, flow) -> bool:
        client_conn = getattr(flow, "client_conn", None)
        if client_conn is None:
            return False
        local_addr = getattr(client_conn, "sockname", None)
        remote_addr = getattr(client_conn, "peername", None)
        if sys.platform != "win32" or not self._reset_tcp_connection(local_addr, remote_addr):
            return self._close_owned_connection(client_conn)
        try:
            flow.live = False
        except Exception:
            pass
        _log(
            "已重置 TCP 连接: "
            f"local={local_addr[0]}:{local_addr[1]} remote={remote_addr[0]}:{remote_addr[1]} "
            f"id={getattr(flow, 'id', '')}"
        )
        return True

    def _close_owned_connection(self, client):
        loop = self._first_text_loop
        if loop is None or not loop.is_running():
            return False

        def close():
            handler = ctx.master.addons.get("proxyserver").connections.get(client.id)
            transport = handler.transports.get(client) if handler else None
            if not transport or not transport.writer or transport.writer.is_closing():
                return False
            transport.writer.close()
            return True

        try:
            current = asyncio.get_running_loop()
        except RuntimeError:
            current = None
        if current is loop:
            return close()

        async def on_loop():
            return close()

        callback = on_loop()
        try:
            task = asyncio.run_coroutine_threadsafe(callback, loop)
        except RuntimeError:
            callback.close()
            return False
        try:
            return task.result(timeout=2)
        except (TimeoutError, RuntimeError, OSError):
            task.cancel()
            return False

    def _reset_tcp_connection(self, local_addr, remote_addr) -> bool:
        if sys.platform != "win32" or not local_addr or not remote_addr:
            return False
        local_host, local_port = local_addr[:2]
        remote_host, remote_port = remote_addr[:2]
        try:
            row = _MibTcpRow()
            row.dwState = _MIB_TCP_STATE_DELETE_TCB
            row.dwLocalAddr = int.from_bytes(socket.inet_aton(local_host), "little")
            row.dwLocalPort = socket.htons(int(local_port))
            row.dwRemoteAddr = int.from_bytes(socket.inet_aton(remote_host), "little")
            row.dwRemotePort = socket.htons(int(remote_port))
            result = ctypes.windll.iphlpapi.SetTcpEntry(ctypes.byref(row))
        except Exception as exc:
            _log(f"重置 TCP 连接异常: local={local_addr} remote={remote_addr} error={exc}")
            return False
        if result != 0:
            _log(f"重置 TCP 连接失败: local={local_addr} remote={remote_addr} code={result}")
            return False
        return True

    def _watch_idle_reselect(self) -> None:
        while not self._stop_event.wait(0.5):
            with self._idle_lock:
                now = time.monotonic()
                if now - self._last_activity < 5.0:
                    continue
                if self._reselect_sent:
                    continue
                self._reselect_sent = True
            self._report_control_event(_RESELECT_EVENT)
            _log("超过 5 秒没有数据输出，重新选举负载")

    def _watch_idle_timeout(self) -> None:
        while not self._stop_event.wait(0.5):
            with self._idle_lock:
                now = time.monotonic()
                if now - self._last_activity < 60.0:
                    continue
                if self._idle_kill_sent:
                    continue
                self._idle_kill_sent = True
            killed = self._kill_active_flows()
            self._report_control_event(_IDLE_TIMEOUT_EVENT)
            if killed > 0:
                _log(f"kill active flows: {killed}")
            _log("超过 60 秒没有数据流出")

    def _watch_manual_kill(self) -> None:
        while not self._stop_event.wait(0.5):
            if self._first_text_timeout_enabled and self._first_text_loop is not None:
                status = self._send_control_message(ProxyControlMessage.FIRST_TEXT_STATUS, read_response=True).split()
                if len(status) == 2:
                    self._first_text_loop.call_soon_threadsafe(
                        self._set_first_text_timeout_enabled, status[0] == PROXY_ACK_YES, float(status[1]), True,
                    )
            if not self._should_manual_disconnect():
                continue
            killed, tracked, reset = self._kill_active_flows_with_stats()
            self._report_control_event(f"{ProxyControlMessage.MANUAL_KILL_RESULT} {killed} {tracked} {reset}")
            _log(f"手动矫正流量，tracked={tracked} reset={reset} killed={killed}")

    def _get_selected_auth(self) -> tuple[str, str, str]:
        port_text = os.environ.get("AUTOLOAD_CONTROL_PORT", "").strip()
        if not port_text:
            return "", "", ""
        try:
            port = int(port_text)
        except ValueError:
            return "", "", ""
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2) as conn:
                conn.settimeout(0.2)
                conn.sendall((ProxyControlMessage.AUTH + "\n").encode("utf-8"))
                with conn.makefile("rb") as reply:
                    data = reply.readline()
        except OSError:
            return "", "", ""
        text = data.decode("utf-8", errors="ignore").strip()
        if not text:
            return "", "", ""
        try:
            auth = json.loads(text)
        except json.JSONDecodeError:
            return text, "", ""
        if not isinstance(auth, dict):
            return "", "", ""
        self._set_first_text_timeout_enabled(auth.get("first_text_timeout") is True,
                                             auth.get("first_text_disabled_at", self._first_text_disabled_at))
        self._manual_auth = auth.get("manual_auth") is True
        self._manual_auth_blocked = auth.get("manual_auth_blocked") is True
        self._disabled_token_digests = set(auth.get("disabled_token_digests", ()))
        self._disabled_account_ids = set(auth.get("disabled_account_ids", ()))
        accounts = auth.get("round_robin_accounts")
        if accounts is None:
            with self._rate_limit_lock:
                self._round_robin_turns.clear()
                self._round_robin_cursor = ""
        self._round_robin_accounts = (
            None if accounts is None else {key: (token, account) for key, token, account in accounts}
        )
        self._round_robin_recovery = auth.get("round_robin_recovery", {})
        self._round_robin_consumed = {thread: turn for thread, turn in self._round_robin_consumed.items()
                                      if thread in self._round_robin_recovery}
        return (
            str(auth.get("access_token") or ""),
            str(auth.get("account_id") or ""),
            str(auth.get("relay_model") or "").strip() if auth.get("credential_type") == CredentialType.RELAY_API else "",
        )

    def _set_first_text_timeout_enabled(self, enabled: bool, disabled_at: float = 0.0, polled: bool = False) -> None:
        if disabled_at < self._first_text_disabled_at or (polled and disabled_at == self._first_text_disabled_at):
            return
        if (self._first_text_timeout_enabled and not enabled) or disabled_at > self._first_text_disabled_at:
            for state in self._first_text_samples.values():
                if state.timer is not None:
                    state.timer.cancel()
                    state.timer = None
            self._progress_switches.clear()
        self._first_text_disabled_at = disabled_at
        self._first_text_timeout_enabled = enabled

    def _is_disabled_auth(self, token, account_id):
        return (account_id in self._disabled_account_ids
                or bool(token and sha256(token.encode()).hexdigest() in self._disabled_token_digests))

    def _round_robin_auth(self, turn, *, reserve=False, connected_token=None):
        with self._rate_limit_lock:
            accounts = self._round_robin_accounts
            bound, failed = self._round_robin_turns.get(turn, (None, set()))
            if bound in accounts and bound not in failed:
                self._round_robin_turns.move_to_end(turn)
                return accounts[bound]
            recovery = self._round_robin_recovery.get(turn[0]) if len(turn) == 2 else None
            if (bound is None and recovery and turn[1] != recovery[0]
                    and self._round_robin_consumed.get(turn[0]) != recovery[0]):
                failed = failed.union(recovery[1])
            else:
                recovery = None
            choices = sorted(accounts.keys() - failed)
            if not choices:
                return "", ""
            key = next((key for key in choices if key > self._round_robin_cursor), choices[0])
            if connected_token:
                key = next((key for key in choices if accounts[key][0] == connected_token), key)
            if reserve:
                if recovery:
                    self._round_robin_consumed[turn[0]] = recovery[0]
                self._round_robin_cursor = key
                self._round_robin_turns[turn] = (key, failed)
                self._round_robin_turns.move_to_end(turn)
                if len(self._round_robin_turns) > 2048:
                    self._round_robin_turns.popitem(last=False)
            return accounts[key]

    @staticmethod
    def _retry_after_seconds(value):
        try:
            if len(value) <= 12 and value.isascii() and value.isdecimal():
                return int(value)
            return max(0, ceil(parsedate_to_datetime(value).timestamp() - time.time()))
        except (TypeError, ValueError, OverflowError, OSError):
            return None

    def _uses_manual_model_auth(self, flow):
        return (self._manual_auth and self._should_use_selected_auth(flow)
                and flow.request.host.lower() in {"chatgpt.com", "chat.openai.com"}
                and flow.request.headers.get("originator") != QUOTA_WARMUP_ORIGINATOR)

    def _rewrite_auth_headers(self, flow: http.HTTPFlow, access_token: str, account_id: str) -> bool:
        if not access_token:
            return False
        headers = flow.request.headers
        rewritten = False
        for key, value in list(headers.items()):
            if not isinstance(value, str) or not value.startswith("Bearer "):
                continue
            headers[key] = f"Bearer {access_token}"
            rewritten = True
        if not account_id or not rewritten:
            return rewritten
        account_header_found = False
        for key in list(headers.keys()):
            if key.lower() == "chatgpt-account-id":
                headers[key] = account_id
                account_header_found = True
        if not account_header_found:
            headers["ChatGPT-Account-ID"] = account_id
        return rewritten

    def _extract_bearer_token(self, flow: http.HTTPFlow) -> str:
        for value in flow.request.headers.values():
            if not isinstance(value, str) or not value.startswith("Bearer "):
                continue
            return value.removeprefix("Bearer ").strip()
        return ""

    def _strip_codex_responses_lite_header(self, flow: http.HTTPFlow) -> None:
        headers = flow.request.headers
        for key in list(headers.keys()):
            if key.lower() == _CODEX_RESPONSES_LITE_HEADER:
                del headers[key]
                _log("已移除 Codex Responses Lite 头，使用完整 Responses 路径")

    def _rewrite_relay_model_in_payload(self, value, relay_model: str) -> tuple[object, bool, str]:
        if isinstance(value, dict):
            changed = False
            original_model = ""
            rewritten: dict[object, object] = {}
            for key, item in value.items():
                if key == "model" and isinstance(item, str) and item != relay_model:
                    rewritten[key] = relay_model
                    changed = True
                    if not original_model:
                        original_model = item
                    continue
                new_item, item_changed, item_original_model = self._rewrite_relay_model_in_payload(item, relay_model)
                rewritten[key] = new_item
                changed = changed or item_changed
                if not original_model:
                    original_model = item_original_model
            return rewritten, changed, original_model
        if isinstance(value, list):
            changed = False
            original_model = ""
            rewritten_items = []
            for item in value:
                new_item, item_changed, item_original_model = self._rewrite_relay_model_in_payload(item, relay_model)
                rewritten_items.append(new_item)
                changed = changed or item_changed
                if not original_model:
                    original_model = item_original_model
            return rewritten_items, changed, original_model
        return value, False, ""

    def _log_relay_model_rewrite(self, original_model: str, relay_model: str) -> None:
        signature = f"{original_model}->{relay_model}"
        if signature == self._last_relay_model_rewrite_log:
            return
        self._last_relay_model_rewrite_log = signature
        _log(f"已强制改写模型: {original_model or '未知'} -> {relay_model}")

    def _rewrite_relay_http_model(self, flow: http.HTTPFlow, relay_model: str) -> bool:
        if not relay_model:
            return False
        body = getattr(flow.request, "raw_content", None) or b""
        if not body:
            return False
        try:
            text = body.decode("utf-8")
            payload = json.loads(text)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return False
        rewritten, changed, original_model = self._rewrite_relay_model_in_payload(payload, relay_model)
        if not changed:
            return False
        try:
            flow.request.set_text(json.dumps(rewritten, ensure_ascii=False, separators=(",", ":")))
        except Exception as exc:
            _log(f"模型改写失败: {exc}")
            return False
        self._log_relay_model_rewrite(original_model, relay_model)
        return True

    def _rewrite_relay_websocket_model(self, flow: http.HTTPFlow, relay_model: str) -> bool:
        if not relay_model:
            return False
        websocket = getattr(flow, "websocket", None)
        messages = getattr(websocket, "messages", None)
        if not messages:
            return False
        message = messages[-1]
        content = getattr(message, "content", None)
        if content is None:
            return False
        if isinstance(content, bytes):
            try:
                text = content.decode("utf-8")
            except UnicodeDecodeError:
                return False
        else:
            text = str(content)
        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            return False
        rewritten, changed, original_model = self._rewrite_relay_model_in_payload(payload, relay_model)
        if not changed:
            return False
        new_text = json.dumps(rewritten, ensure_ascii=False, separators=(",", ":"))
        try:
            message.content = new_text.encode("utf-8") if isinstance(content, bytes) else new_text
        except Exception as exc:
            _log(f"WebSocket 模型改写失败: {exc}")
            return False
        self._log_relay_model_rewrite(original_model, relay_model)
        return True

    def _should_use_selected_auth(self, flow: http.HTTPFlow) -> bool:
        request = flow.request
        path = str(getattr(request, "path", "") or "").lower()
        path = path.split("?", 1)[0].rstrip("/")
        return path.endswith("/responses") or "/responses/" in path

    def _is_workspace_discovery(self, flow: http.HTTPFlow) -> bool:
        path = str(getattr(flow.request, "path", "") or "").lower()
        parts = path.split("?", 1)[0].rstrip("/").split("/")
        return (
            parts[-2:] == ["accounts", "check"]
            or parts[-3:-1] == ["accounts", "check"]
            or parts[-3:] == ["accounts", "optimized", "check"]
        )

    def _is_workspace_settings(self, flow: http.HTTPFlow) -> bool:
        path = str(getattr(flow.request, "path", "") or "").lower()
        parts = path.split("?", 1)[0].rstrip("/").split("/")
        return len(parts) >= 3 and parts[-3] == "accounts" and bool(parts[-2]) and parts[-1] == "settings"

    def _is_quota_request(self, flow: http.HTTPFlow) -> bool:
        path = flow.request.path.split("?", 1)[0].rstrip("/").lower()
        return path.endswith("/wham/usage") and getattr(flow.request, "method", "") == "GET"

    def _is_account_setup_request(self, flow: http.HTTPFlow) -> bool:
        path = str(getattr(flow.request, "path", "") or "").lower()
        route, _, query = path.partition("?")
        return (
            self._is_workspace_discovery(flow)
            or self._is_workspace_settings(flow)
            or route.rstrip("/").endswith(("/wham/config/bundle", "/settings/user"))
            or (not self._should_use_selected_auth(flow) and any(
                part.split("=", 1)[0] == "account_id" for part in query.split("&")
            ))
        )

    def _protect_selected_auth_unauthorized_response(self, flow: http.HTTPFlow) -> bool:
        resp = flow.response
        metadata = getattr(flow, "metadata", None)
        if resp is None or resp.status_code != 401 or not isinstance(metadata, dict):
            return False
        selected_token = str(metadata.get(_SELECTED_AUTH_METADATA_KEY) or "").strip()
        if not selected_token:
            return False

        payload = json.dumps(
            {
                "error": {
                    "message": "负载账号请求返回 401，请检查该账号或稍后重试。",
                    "type": "invalid_request_error",
                    "code": "autoload_account_auth_failed",
                }
            },
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        for header_name in ("www-authenticate", "content-encoding", "transfer-encoding"):
            resp.headers.pop(header_name, None)
        resp.status_code = 400
        resp.headers["content-type"] = "application/json; charset=utf-8"
        resp.headers["content-length"] = str(len(payload))
        resp.raw_content = payload
        _log("负载账号的 Responses 请求返回 401，已转换为不可自动重试的 400，避免触发 Codex 登出")
        return True

    def _estimate_http_bytes(self, headers, body) -> int:
        total = 0
        for key, value in headers.items():
            total += len(str(key).encode("utf-8", errors="ignore"))
            total += len(str(value).encode("utf-8", errors="ignore"))
            total += 4
        if body:
            total += len(body)
        return total

    def _report_traffic(self) -> None:
        self._report_control_event(f"{ProxyControlMessage.TRAFFIC} {self._upload_bytes} {self._download_bytes}")

    def _report_token_speed(self, data: dict) -> bool:
        return self._send_control_message(ProxyControlMessage.TOKEN_SPEED + " " + json.dumps(data, separators=(",", ":")),
                                          read_response=True) == PROXY_ACK_OK

    def responseheaders(self, flow: http.HTTPFlow) -> None:
        resp = flow.response
        trace = flow.metadata.get("model_request_trace")
        if resp is not None and trace is not None:
            request_id, turn_ids = trace
            self._log_model_request(flow, "response_headers", request_id, turn_ids, status=resp.status_code)
        if resp is None or resp.status_code == 101:
            return
        self._remember_rate_limit_flow("http:" + flow.id, flow)
        if resp.status_code == 429:
            retry_after = self._retry_after_seconds(resp.headers.get("retry-after", "").strip())
            self._report_rate_limit_result(flow, "http", limited=True, http_429=True, retry_after=retry_after)
        content_type = resp.headers.get("content-type", "").lower()
        if resp.status_code != 200 or "text/event-stream" not in content_type:
            self._finish_first_text(flow.id, "http")
        if "text/event-stream" not in content_type and not resp.stream and not (resp.status_code == 200 and self._should_use_selected_auth(flow)):
            return
        previous_stream = resp.stream
        encoding = resp.headers.get("content-encoding", "").strip().lower()
        speed_key = ("sse:" if "text/event-stream" in content_type else "http:") + flow.id
        self._remember_rate_limit_flow(speed_key, flow)
        flow.metadata["token_speed_key"] = speed_key
        flow.metadata["token_speed_stream"] = True

        def observe(chunk):
            if chunk:
                self._mark_activity()
                self._download_bytes += len(chunk)
                self._token_speed.observe(speed_key, chunk, encoding)
            return previous_stream(chunk) if callable(previous_stream) else chunk

        resp.stream = observe

    def _report_access_token_used(self, access_token: str, workspace_discovery: bool = False,
                                  *, turn_retry: bool = False) -> None:
        tag = ProxyControlMessage.TURN_RETRY if turn_retry else (
            ProxyControlMessage.DISCOVERY if workspace_discovery else ""
        )
        self._report_control_event(" ".join(part for part in (ProxyControlMessage.USED, access_token, tag) if part))

    def _report_control_event(self, event_name: str) -> None:
        self._send_control_message(event_name)

    def _send_control_message(self, message: str, read_response: bool = False, response_timeout: float = 0.2) -> str:
        port_text = os.environ.get("AUTOLOAD_CONTROL_PORT", "").strip()
        if not port_text:
            return ""
        try:
            port = int(port_text)
        except ValueError:
            return ""
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2) as conn:
                conn.settimeout(response_timeout)
                conn.sendall(f"{message}\n".encode("utf-8"))
                if not read_response:
                    return ""
                try:
                    with conn.makefile("rb") as reply:
                        data = reply.readline(16384)
                except OSError:
                    return ""
        except OSError:
            return ""
        return data.decode("utf-8", errors="ignore").strip()

    def handle_ping_pong_log(self) -> None:
        scope = self._send_control_message(ProxyControlMessage.PINGPONG, read_response=True)
        if len(scope) == 64 and all(char in "0123456789abcdef" for char in scope):
            killed = self._disconnect_idle_websockets(scope)
            self._report_control_event(f"{ProxyControlMessage.KILL_RESULT} {killed}")
            if killed > 0:
                _log(f"ping/pong 命中，已断开 {killed} 个代理连接")
            else:
                _log("ping/pong 命中，但未找到可断开的代理连接")

    def _disconnect_idle_websockets(self, old_token_digest: str) -> int:
        self._cleanup_flows()
        with self._flow_lock:
            flows = tuple(self._live_flows.values())
        killed = 0
        for flow in flows:
            if (getattr(flow, "websocket", None) is None or not self._should_use_selected_auth(flow)
                    or flow.metadata.get("first_text_ws_pending")
                    or flow.metadata.get("first_text_ws_overflow")):
                continue
            token = flow.metadata.get("rate_limit_usage_token")
            client = getattr(flow, "client_conn", None)
            if (not token or sha256(token.encode()).hexdigest() != old_token_digest or client is None
                    or any(other is not flow and getattr(other, "client_conn", None) is client for other in flows)):
                continue
            killed += self._reset_flow_tcp_connection(flow)
        return killed

    def _should_manual_disconnect(self) -> bool:
        return self._send_control_message(ProxyControlMessage.MANUAL_KILL, read_response=True) == PROXY_ACK_YES

    def client_connected(self, *args, **kwargs) -> None:
        self._mark_activity()
        return None

    def client_disconnected(self, *args, **kwargs) -> None:
        self._cleanup_flows()
        return None

    def server_connect(self, *args, **kwargs) -> None:
        self._mark_activity()
        return None

    def server_connected(self, *args, **kwargs) -> None:
        self._mark_activity()
        return None

    def tls_established_client(self, *args, **kwargs) -> None:
        self._mark_activity()
        return None

    def tls_established_server(self, *args, **kwargs) -> None:
        self._mark_activity()
        return None

    def tcp_start(self, flow) -> None:
        self._mark_activity()
        self._track_flow(flow)
        return None

    def tcp_end(self, flow) -> None:
        self._cleanup_flows()
        return None

    def request(self, flow: http.HTTPFlow) -> None:
        self._mark_activity()
        self._track_flow(flow)
        self._cleanup_flows()
        original_token = self._extract_bearer_token(flow)
        selected_token, selected_account_id, relay_model = self._get_selected_auth()
        use_selected_auth = self._should_use_selected_auth(flow)
        manual_model_auth = self._uses_manual_model_auth(flow)
        if self._manual_auth and not manual_model_auth:
            selected_token = selected_account_id = ""
        is_model_http = use_selected_auth and flow.request.method == "POST"
        model_request = None
        if is_model_http and not relay_model:
            try:
                model_request = json.loads(flow.request.get_text(strict=False) or "")
            except ValueError:
                pass
        request = model_request if self._first_text_timeout_enabled else None
        turn_ids = ()
        turn_retry = False
        is_model_upgrade = flow.request.headers.get("upgrade", "").lower() == "websocket"
        if (self._round_robin_accounts is not None and original_token and use_selected_auth
                and flow.request.headers.get("originator") != QUOTA_WARMUP_ORIGINATOR):
            turn_ids = self._codex_turn_ids(flow.request.headers.get(_CODEX_TURN_METADATA_HEADER))
            generates = isinstance(model_request, dict) and model_request.get("generate") is not False
            turn = turn_ids or (flow.id,)
            if is_model_upgrade or generates:
                selected_token, selected_account_id = self._round_robin_auth(turn, reserve=generates)
                if not selected_token:
                    if turn_ids:
                        self._report_control_event(" ".join((ProxyControlMessage.AUTOLOAD_NO_CANDIDATES, *turn_ids)))
                    flow.response = http.Response.make(503, b'{"error":{"code":"autoload_no_candidates"}}',
                                                       {"content-type": "application/json"})
                    return
                if generates:
                    flow.metadata["round_robin_http"] = turn
                    request = model_request
        if self._first_text_timeout_enabled and use_selected_auth and not relay_model and not self._manual_auth:
            if is_model_http:
                if (isinstance(request, dict) and request.get("stream") is True
                        and not request.get("previous_response_id") and request.get("generate") is not False):
                    turn_ids = self._codex_turn_ids(flow.request.headers.get(_CODEX_TURN_METADATA_HEADER))
            elif flow.request.headers.get("upgrade", "").lower() == "websocket":
                turn_ids = self._codex_turn_ids(flow.request.headers.get(_CODEX_TURN_METADATA_HEADER))
            if turn_ids and selected_token and original_token:
                backup = self._take_progress_backup(turn_ids)
                if backup and not self._is_disabled_auth(*backup):
                    selected_token, selected_account_id = backup
                    turn_retry = True
        if self._is_disabled_auth(selected_token, selected_account_id):
            selected_token = selected_account_id = ""
            turn_retry = False
        if relay_model and use_selected_auth:
            self._strip_codex_responses_lite_header(flow)
            self._rewrite_relay_http_model(flow, relay_model)
        selected_auth_replaced = False
        quota_request = self._is_quota_request(flow)
        if selected_token and not quota_request and not self._is_account_setup_request(flow):
            selected_auth_replaced = self._rewrite_auth_headers(
                flow,
                selected_token,
                selected_account_id,
            ) and selected_token != original_token
        metadata = getattr(flow, "metadata", None)
        if isinstance(metadata, dict):
            metadata[_SELECTED_AUTH_METADATA_KEY] = selected_token if selected_auth_replaced and not manual_model_auth else ""
        usage_token = selected_token if selected_auth_replaced else original_token
        if use_selected_auth and (
            (manual_model_auth and self._manual_auth_blocked)
            or self._is_disabled_auth(usage_token, flow.request.headers.get("chatgpt-account-id", ""))
        ):
            _log("已阻止使用禁用账号发起模型请求")
            flow.response = http.Response.make(403, b'{"error":{"code":"account_disabled"}}',
                                               {"content-type": "application/json"})
            return
        flow.metadata["rate_limit_usage_token"] = usage_token
        if use_selected_auth and (is_model_http or is_model_upgrade):
            request_id = "http" if is_model_http else "upgrade"
            trace_turn = self._codex_turn_ids(flow.request.headers.get(_CODEX_TURN_METADATA_HEADER))
            flow.metadata["model_request_trace"] = (request_id, trace_turn)
            route = "original"
            if selected_auth_replaced:
                route = "current" if manual_model_auth else "selected"
            if turn_retry:
                route = "backup"
            self._log_model_request(flow, "request", request_id, trace_turn, route=route)
        if turn_retry and flow.request.method != "POST":
            flow.metadata["ws_last_turn"] = turn_ids
        if usage_token and not quota_request:
            self._report_access_token_used(usage_token, self._is_workspace_discovery(flow), turn_retry=turn_retry)
        if (usage_token and isinstance(model_request, dict) and model_request.get("generate") is not False
                and flow.request.headers.get("originator") != QUOTA_WARMUP_ORIGINATOR):
            self._report_control_event(f"{ProxyControlMessage.MODEL_AUTH_USED} {usage_token}")
        self._upload_bytes += self._estimate_http_bytes(flow.request.headers, flow.request.raw_content)
        self._report_traffic()
        if usage_token and isinstance(request, dict) and request.get("stream") is True:
            self._start_first_text(flow, "http", time.monotonic(), request,
                                   len(flow.request.content or b""), turn_ids)

    def response(self, flow: http.HTTPFlow) -> None:
        self._mark_activity()
        self._track_flow(flow)
        self._cleanup_flows()
        resp = flow.response
        if resp is None:
            return
        streamed = flow.metadata.get("token_speed_stream")
        if not streamed and (resp.status_code >= 400 or "json" in resp.headers.get("content-type", "").lower()):
            try:
                payload = json.loads(resp.get_text(strict=False) or "")
            except (ValueError, UnicodeError):
                payload = None
            self._inspect_error_payload(flow, payload, "http")
            if self._is_successful_model_response(flow, payload, buffered=True):
                self._report_rate_limit_result(flow, "http", limited=False)
        if self._is_account_setup_request(flow):
            path = str(getattr(flow.request, "path", "") or "").split("?", 1)[0]
            if self._is_workspace_settings(flow):
                path = "/accounts/{id}/settings"
            _log(f"账号初始化请求: {flow.request.method} {path} -> {resp.status_code}")
        if streamed:
            self._token_speed.end(
                flow.metadata["token_speed_key"],
                on_complete=lambda: self._stream_finished(flow),
            )
        elif resp.status_code != 101:
            self._finish_first_text(flow.id, "http")
            self._token_speed.observe("http:" + flow.id, resp.raw_content or b"", resp.headers.get("content-encoding", "").strip().lower())
            self._token_speed.end("http:" + flow.id)
        self._protect_selected_auth_unauthorized_response(flow)
        self._download_bytes += self._estimate_http_bytes(resp.headers, resp.raw_content)
        self._report_traffic()

    def websocket_message(self, flow: http.HTTPFlow) -> None:
        received_at = time.monotonic()
        self._mark_activity()
        self._track_flow(flow)
        if flow.websocket and flow.websocket.messages:
            message = flow.websocket.messages[-1]
            if message.from_client:
                selected_token, _selected_account_id, relay_model = self._get_selected_auth()
                if self._manual_auth and not self._uses_manual_model_auth(flow):
                    selected_token = ""
                if relay_model:
                    self._rewrite_relay_websocket_model(flow, relay_model)
                if self._first_text_websocket_request(
                    flow, message.content, received_at, selected_token if not relay_model else "",
                ):
                    message.drop()
            else:
                try:
                    payload = json.loads(message.content)
                except (ValueError, UnicodeError):
                    payload = None
                self._observe_websocket_response(flow, payload, received_at)
                self._token_speed.observe("ws:" + flow.id, message.content)
                self._token_speed.message_end("ws:" + flow.id)
        return None

    def _remember_rate_limit_flow(self, key, flow):
        with self._rate_limit_lock:
            self._rate_limit_flows[key] = flow
            while len(self._rate_limit_flows) > 256:
                self._rate_limit_flows.pop(next(iter(self._rate_limit_flows)))

    def _observe_error_payload(self, key, payload, received_at):
        with self._rate_limit_lock:
            flow = self._rate_limit_flows.get(key)
        if flow is not None:
            self._inspect_error_payload(flow, payload, "http")
            if flow.metadata.get("token_speed_stream") and self._is_successful_model_response(
                flow, payload, buffered=not key.startswith("sse:"),
            ):
                flow.metadata["model_response_completed"] = True
            loop = self._first_text_loop
            if loop is not None and key.startswith("sse:") and not self._stop_event.is_set():
                loop.call_soon_threadsafe(self._observe_first_text, flow, payload, received_at, "http")

    def _stream_finished(self, flow):
        loop = self._first_text_loop
        if loop is not None and not self._stop_event.is_set():
            loop.call_soon_threadsafe(self._finish_http_model_response, flow)
        elif loop is None:
            self._finish_http_model_response(flow)

    def _finish_http_model_response(self, flow):
        self._finish_first_text(flow.id, "http")
        if flow.metadata.pop("model_response_completed", False):
            if self._first_text_loop is None:
                self._report_rate_limit_result(flow, "http", limited=False)
            else:
                self._first_text_loop.create_task(asyncio.to_thread(
                    self._report_rate_limit_result, flow, "http", limited=False,
                ))

    def _is_successful_model_response(self, flow, payload, *, buffered=False):
        if not isinstance(payload, dict) or not self._should_use_selected_auth(flow):
            return False
        if getattr(flow, "websocket", None) is None and not 200 <= flow.response.status_code < 300:
            return False
        if payload.get("error"):
            return False
        event = payload.get("type")
        response = payload.get("response")
        if buffered and payload.get("object") == "response":
            response = payload
        elif event not in ("response.completed", "response.done"):
            return False
        if not isinstance(response, dict) or response.get("error"):
            return False
        status = response.get("status")
        return status == "completed" or (event == "response.completed" and status is None)

    def _first_text_websocket_request(self, flow, content, received_at, selected_token=""):
        if not self._should_use_selected_auth(flow):
            return
        try:
            request = json.loads(content)
        except (ValueError, UnicodeError):
            return
        if not isinstance(request, dict):
            return
        pending = flow.metadata.setdefault("first_text_ws_pending", [])
        if request.get("type") == "response.interrupt":
            response_id = request.get("response_id")
            for item in pending:
                if response_id and item.response_id == response_id:
                    item.interrupted = True
                    self._finish_first_text(flow.id, item.key)
            return
        if request.get("type") != "response.create":
            return
        sequence = flow.metadata.get("rate_limit_ws_sequence", 0) + 1
        item = WebSocketResponse(f"ws:{sequence}", request)
        token = flow.metadata.get("rate_limit_usage_token")
        headers = getattr(flow.request, "headers", {})
        disabled = self._is_disabled_auth(token, headers.get("chatgpt-account-id", ""))
        manual_mismatch = self._uses_manual_model_auth(flow) and (
            self._manual_auth_blocked or bool(selected_token and token != selected_token)
        )
        if disabled or manual_mismatch:
            if not self._close_http1_client(flow):
                self._reset_flow_tcp_connection(flow)
            reason = "disabled_account" if disabled else "manual_account_changed"
            self._log_model_request(flow, "local_abort", item.key, self._codex_turn_ids(item.turn_metadata), reason=reason)
            return True
        if len(pending) >= 128:
            flow.metadata["first_text_ws_overflow"] = True
            return
        if item.generates and token:
            turn_ids = self._codex_turn_ids(item.turn_metadata)
            if self._round_robin_accounts is not None:
                if not turn_ids and not flow.metadata.get("ws_last_turn"):
                    turn_ids = flow.metadata.get("model_request_trace", ("", ()))[1]
                turn = turn_ids or (flow.id,)
                selected_token, _ = self._round_robin_auth(
                    turn, reserve=True, connected_token=None if turn_ids else token,
                )
                if token != selected_token:
                    if not selected_token and turn_ids:
                        self._report_control_event(" ".join((ProxyControlMessage.AUTOLOAD_NO_CANDIDATES, *turn_ids)))
                    if not self._close_http1_client(flow):
                        self._reset_flow_tcp_connection(flow)
                    self._log_model_request(flow, "local_abort", item.key, turn_ids, reason="round_robin_account")
                    return True
                flow.metadata.setdefault("round_robin_ws", {})[item.key] = turn
            elif (turn_ids and selected_token and token != selected_token
                    and turn_ids != flow.metadata.get("ws_last_turn")
                    and not pending and not flow.metadata.get("first_text_ws_overflow")
                    and self._close_http1_client(flow)):
                _log(f"旧 WebSocket 授权与负载目标不同，新轮次重连: flow={flow.id}")
                self._log_model_request(flow, "local_abort", item.key, turn_ids, reason="stale_websocket")
                return True
            self._report_control_event(f"{ProxyControlMessage.MODEL_AUTH_USED} {token}")
            self._log_model_request(flow, "request", item.key, turn_ids)
            if turn_ids:
                flow.metadata["ws_last_turn"] = turn_ids
            # 原连接可能由预热建立。同一轮用生成帧标记，换授权时匹配重连握手。
            self._start_first_text(flow, item.key, received_at, request, len(content), turn_ids)
        flow.metadata["rate_limit_ws_sequence"] = sequence
        pending.append(item)

    def _observe_websocket_response(self, flow, payload, received_at):
        if not isinstance(payload, dict) or not isinstance(event := payload.get("type"), str):
            return
        response = payload.get("response")
        response_id = payload.get("response_id") or (response.get("id") if isinstance(response, dict) else None)
        response_id = response_id if isinstance(response_id, str) else ""
        finished = flow.metadata.setdefault("first_text_ws_finished", deque(maxlen=128))
        if response_id and response_id in finished:
            return
        pending = flow.metadata.get("first_text_ws_pending", [])
        item = next((item for item in pending if response_id and item.response_id == response_id), None)
        lane = payload.get("stream_id")
        if item is None and (event == "response.created" or event in RESPONSE_TERMINAL_EVENTS):
            item = next((item for item in pending if not item.response_id
                         and (lane is None or item.lane == lane)), None)
        elif item is None and event in _RESPONSE_PROGRESS_EVENTS:
            # 创建事件缺失时，仅在候选轮次唯一时补建关联。
            candidates = [item for item in pending if (lane is None or item.lane == lane)
                          and (not response_id or not item.response_id)]
            if not response_id and event == "response.output_text.delta":
                candidates = [item for item in candidates if item.generates]
            if len(candidates) == 1:
                item = candidates[0]
        if (item is None and not response_id and lane is None and len(pending) == 1
                and event in RESPONSE_TERMINAL_EVENTS):
            item = pending[0]
        if item is None:
            if event in _RESPONSE_PROGRESS_EVENTS and pending and event != "response.output_text.delta":
                _log(f"响应进度未匹配: flow={flow.id} event={event} pending={len(pending)} at={received_at:.3f}")
            if not pending and not self._should_use_selected_auth(flow):
                self._inspect_error_payload(flow, payload, response_id or "ws")
            return
        if response_id:
            item.response_id = response_id
        self._inspect_error_payload(flow, payload, item.key)
        if item.generates and not item.interrupted:
            self._observe_first_text(flow, payload, received_at, item.key)
            if self._is_successful_model_response(flow, payload):
                self._report_rate_limit_result(flow, item.key, limited=False)
        if event in RESPONSE_TERMINAL_EVENTS:
            flow.metadata.get("round_robin_ws", {}).pop(item.key, None)
            if item.response_id:
                finished.append(item.response_id)
            pending.remove(item)

    def _start_first_text(self, flow, request_id, received_at, request=None, body_size=0, turn_ids=()):
        if self._first_text_loop is None:
            return
        key = (flow.id, request_id)
        token = flow.metadata.get("rate_limit_usage_token", "")
        state = FirstTextSample(request_id, received_at, token)
        state.turn_ids = turn_ids
        model = request.get("model") if request else None
        if isinstance(model, str) and model:
            waiting = sum(pending.token == token for pending in self._first_text_samples.values())
            size_group = (body_size >= 64 * 1024) + (body_size >= 512 * 1024)
            state.progress_group = (model, size_group, bool(request.get("previous_response_id")), min(waiting, 2))
            recent = self._progress_history.get(state.progress_group, ())
            delays = sorted(delay for at, delay in recent if 0 <= received_at - at <= 1800)
            if len(delays) >= 8:
                p90 = delays[ceil(0.9 * len(delays)) - 1]
                state.progress_timeout = min(RESPONSE_PROGRESS_TIMEOUT_MAX_SECONDS,
                                             max(RESPONSE_PROGRESS_TIMEOUT_MIN_SECONDS, 1.5 * p90))
        self._first_text_samples[key] = state
        self._arm_first_text(flow, key, state, received_at)
        return state

    def _record_response_progress(self, state, received_at):
        group = state.progress_group
        if group is None or state.created < state.started_at:
            return
        history = self._progress_history.setdefault(group, deque(maxlen=32))
        history.append((received_at, state.created - state.started_at))
        self._progress_history.move_to_end(group)
        if len(self._progress_history) > 64:
            self._progress_history.popitem(last=False)

    def _arm_first_text(self, flow, key, state, since):
        if self._first_text_timeout_enabled and state.started_at >= self._first_text_disabled_at:
            remaining = max(0, since + FIRST_TEXT_TIMEOUT_SECONDS - time.monotonic())
            state.timer = self._first_text_loop.call_later(
                remaining, self._first_text_deadline, flow, key, state, since,
            )

    def _observe_first_text(self, flow, payload, received_at, request_id):
        loop = self._first_text_loop
        if loop is None or not isinstance(payload, dict) or not self._should_use_selected_auth(flow):
            return
        token = flow.metadata.get("rate_limit_usage_token")
        if not token:
            return
        key = (flow.id, request_id)
        event = payload.get("type")
        if not isinstance(event, str):
            return
        state = self._first_text_samples.get(key)
        first_text = event == "response.output_text.delta" and isinstance(payload.get("delta"), str) and payload["delta"]
        tool_output = event in {"response.function_call_arguments.delta", "response.custom_tool_call_input.delta"}
        if state and state.turn_ids and not state.output_reported and (first_text or tool_output and payload.get("delta")):
            state.output_reported = True
            account_label = sha256(token.encode()).hexdigest()[:12]
            switch = self._progress_switches.get(state.turn_ids)
            if switch and switch.backup and token == switch.backup[0]:
                switch.backup = None
            loop.create_task(asyncio.to_thread(self._report_control_event, " ".join((
                ProxyControlMessage.MODEL_OUTPUT, *state.turn_ids, account_label,
            ))))
        if event in RESPONSE_TERMINAL_EVENTS:
            self._finish_first_text(*key)
            return
        if event in _RESPONSE_PROGRESS_EVENTS and (state is None or state.created is None):
            started = flow.metadata.setdefault("first_text_started", deque(maxlen=64))
            if request_id in started:
                return
            started.append(request_id)
            if state is None:
                state = self._first_text_samples[key] = FirstTextSample(request_id, received_at)
            else:
                self._log_model_request(flow, "first_model_progress", request_id, state.turn_ids,
                                        upstream_event=event, elapsed=f"{received_at - state.started_at:.3f}s")
                if received_at - state.started_at >= FIRST_TEXT_TIMEOUT_SECONDS:
                    _log(f"模型响应进度到达: flow={flow.id} request={request_id} "
                         f"event={event} elapsed={received_at - state.started_at:.3f}s")
            if first_text:
                # 首个已关联事件就是文字，无从计算响应开始到出字的间隔。
                self._finish_first_text(*key)
                return
            state.created = received_at
            if not state.expired:
                if state.timer is not None:
                    state.timer.cancel()
                self._arm_first_text(flow, key, state, received_at)
        if state and first_text:
            delay = max(0, received_at - state.created)
            deadline = state.created + FIRST_TEXT_TIMEOUT_SECONDS
            if received_at >= deadline:
                self._expire_first_text(flow, key, state)
            self._finish_first_text(*key)
            if state.expired:
                state.late_delay = delay
            else:
                if received_at < deadline:
                    self._record_response_progress(state, received_at)
                loop.create_task(self._report_first_text_delay(token, state.created, delay))
        elif state and event == "response.output_item.added" and state.timer is not None:
            item = payload.get("item")
            if isinstance(item, dict) and str(item.get("type", "")).endswith("_call"):
                state.timer.cancel()
                state.timer = None

    def _finish_first_text(self, flow_id, request_id=None):
        keys = [(flow_id, request_id)] if request_id is not None else [
            key for key in self._first_text_samples if key[0] == flow_id
        ]
        for key in keys:
            state = self._first_text_samples.pop(key, None)
            if state and state.timer is not None:
                state.timer.cancel()

    def _first_text_deadline(self, flow, key, state, since, progress_limit=False):
        # SSE 解码在后台进行，先处理截止前已经到达代理的响应片段。
        stream_key = flow.metadata.get("token_speed_key") if state.request_id == "http" else None
        if stream_key:
            loop = self._first_text_loop
            self._token_speed.after_observations(
                stream_key,
                lambda: loop.call_soon_threadsafe(self._expire_first_text, flow, key, state, since, progress_limit),
            )
        else:
            self._expire_first_text(flow, key, state, since, progress_limit)

    def _expire_first_text(self, flow, key, state, since=None, progress_limit=False):
        phase_start = state.created if state.created is not None else state.started_at
        if (not self._first_text_timeout_enabled or self._first_text_samples.get(key) is not state
                or not flow.live or state.expired
                or (since is not None and phase_start != since)
                or state.timer is None or state.timer.cancelled()):
            return
        if state.created is None:
            elapsed = time.monotonic() - state.started_at
            if progress_limit:
                if state.turn_ids:
                    if state.turn_ids in self._progress_switch_pending:
                        state.timer = self._first_text_loop.call_later(
                            0.25, self._first_text_deadline, flow, key, state, state.started_at, True,
                        )
                    else:
                        self._progress_switch_pending.add(state.turn_ids)
                        self._first_text_loop.create_task(
                            self._switch_before_response_progress(flow, key, state, hard_deadline=True),
                        )
                    return
                disconnected = self._disconnect_first_text(flow, state)
                self._log_model_request(flow, "local_abort" if disconnected else "local_abort_skipped",
                                        state.request_id, state.turn_ids, reason="response_progress_deadline")
                _log(f"等待模型响应进度超时: flow={flow.id} request={state.request_id} "
                     f"elapsed={elapsed:.3f}s limit={state.progress_timeout:.3f}s disconnected={disconnected}")
                if disconnected:
                    self._finish_first_text(*key)
                else:
                    state.timer = None
            else:
                _log(f"等待模型响应进度: flow={flow.id} request={state.request_id} "
                     f"elapsed={elapsed:.3f}s limit={state.progress_timeout:.3f}s group={state.progress_group!r}")
                state.timer = self._first_text_loop.call_later(
                    max(0, state.progress_timeout - elapsed),
                    self._first_text_deadline, flow, key, state, state.started_at, True,
                )
                if (state.turn_ids and state.turn_ids not in self._progress_switch_pending
                        and state.turn_ids not in self._progress_switches
                        and self._disconnect_first_text(flow, state, check_only=True)):
                    self._progress_switch_pending.add(state.turn_ids)
                    self._first_text_loop.create_task(self._switch_before_response_progress(flow, key, state))
            return
        with self._rate_limit_lock:
            if state.request_id in flow.metadata.get("rate_limit_reported", ()):
                return
            flow.metadata.setdefault("first_text_pending", {})[state.request_id] = None
        state.expired = True
        state.timeout_phase = "text"
        created = f"{state.created:.3f}"
        token = flow.metadata["rate_limit_usage_token"]
        _log(f"模型请求超时: account={sha256(token.encode()).hexdigest()[:12]} "
             f"flow={flow.id} request={state.request_id} phase={state.timeout_phase} "
             f"sent={state.started_at:.3f} created={created}")
        self._first_text_loop.create_task(self._apply_first_text_timeout(flow, key, state))

    async def _report_first_text_delay(self, token, created, delay):
        await asyncio.to_thread(self._report_control_event,
                                f"{ProxyControlMessage.FIRST_TEXT_DELAY} {token} {created} {delay}")

    async def _apply_first_text_timeout(self, flow, key, state):
        token = flow.metadata["rate_limit_usage_token"]
        message = f"{ProxyControlMessage.FIRST_TEXT_TIMEOUT} {token} {state.created} {state.timeout_phase} {state.started_at}"
        ack = await asyncio.to_thread(self._send_control_message, message, True, 1.5)
        with self._rate_limit_lock:
            deferred = flow.metadata["first_text_pending"].pop(state.request_id, None)
            if ack in (PROXY_ACK_OK, PROXY_ACK_YES):
                flow.metadata.setdefault("rate_limit_reported", deque(maxlen=256)).append(state.request_id)
        if ack in (PROXY_ACK_OK, PROXY_ACK_YES):
            if (ack == PROXY_ACK_YES and flow.live and self._first_text_samples.get(key) is state
                    and state.timer is not None and not state.timer.cancelled()):
                disconnected = self._disconnect_first_text(flow, state)
                self._log_model_request(flow, "local_abort" if disconnected else "local_abort_skipped",
                                        state.request_id, state.turn_ids, reason="first_text_deadline")
                _log(f"超时断连: flow={flow.id} request={state.request_id} "
                     f"phase={state.timeout_phase} disconnected={disconnected}")
                if not disconnected and state.turn_ids:
                    await asyncio.to_thread(self._report_control_event, " ".join((
                        ProxyControlMessage.FIRST_TEXT_RECOVER, token, *state.turn_ids,
                    )))
        else:
            state.expired = False
            if deferred is not None:
                await asyncio.to_thread(self._report_rate_limit_result, flow, state.request_id,
                                        limited=deferred[0], capacity=deferred[1], http_429=deferred[2],
                                        retry_after=deferred[3])
            if state.late_delay is not None:
                await self._report_first_text_delay(token, state.created, state.late_delay)

    def _take_progress_backup(self, turn_ids):
        switch = self._progress_switches.get(turn_ids)
        if switch and time.monotonic() - switch.started_at < 120:
            return switch.backup
        return None

    async def _switch_before_response_progress(self, flow, key, state, *, hard_deadline=False):
        turn_ids = state.turn_ids
        switch = self._progress_switches.get(turn_ids) or ProgressFailover(time.monotonic())
        headers = getattr(flow.request, "headers", {})
        source = headers.get("chatgpt-account-id") or state.token
        failed = switch.failed | {sha256(source.encode()).hexdigest()}

        def stop(reason):
            if hard_deadline:
                switch.failed = failed
                switch.backup = None
                remember()
                state.timer = None
                self._log_model_request(flow, "progress_failover_stopped", state.request_id, turn_ids, reason=reason)

        def remember():
            self._progress_switches[turn_ids] = switch
            self._progress_switches.move_to_end(turn_ids)
            if len(self._progress_switches) > 512:
                self._progress_switches.popitem(last=False)

        try:
            if hard_deadline and not self._disconnect_first_text(flow, state, check_only=True):
                stop("request_not_isolatable")
                return
            if switch.switches >= 4 or len(failed) > 4 or time.monotonic() - switch.started_at >= 120:
                stop("retry_budget_exhausted")
                return
            command = " ".join((ProxyControlMessage.RESPONSE_PROGRESS_BACKUP, state.token,
                                "hard" if hard_deadline else "early", *sorted(failed)))
            reply = await asyncio.to_thread(
                self._send_control_message, command, True, 0.5,
            )
            with self._rate_limit_lock:
                reported = state.request_id in flow.metadata.get("rate_limit_reported", ())
            if (reported or not self._first_text_timeout_enabled or not flow.live or state.created is not None
                    or state.started_at < self._first_text_disabled_at
                    or self._first_text_samples.get(key) is not state):
                return
            if not reply:
                stop("backup_lookup_failed")
                return
            backup = json.loads(reply)
            if not isinstance(backup, dict):
                stop("backup_lookup_failed")
                return
            token = backup.get("access_token")
            account_id = backup.get("account_id")
            if not isinstance(token, str) or not token or token == state.token or not isinstance(account_id, str):
                stop("no_untried_account")
                return
            if sha256((account_id or token).encode()).hexdigest() in failed:
                stop("backup_already_tried")
                return
            if not self._disconnect_first_text(flow, state):
                stop("request_not_isolatable")
                return
            switch.failed = failed
            switch.backup = (token, account_id)
            switch.switches += 1
            remember()
            self._finish_first_text(*key)
            self._log_model_request(flow, "local_abort", state.request_id, state.turn_ids,
                                    reason="progress_account_switch" if hard_deadline else "early_account_switch",
                                    backup=sha256(token.encode()).hexdigest()[:12], tried=len(failed))
        except ValueError:
            stop("backup_lookup_failed")
        finally:
            self._progress_switch_pending.discard(state.turn_ids)

    def _disconnect_first_text(self, flow, state, *, check_only=False):
        if state.request_id != "http":
            pending = flow.metadata.get("first_text_ws_pending", ())
            if flow.metadata.get("first_text_ws_overflow") or any(
                item.generates and item.key != state.request_id for item in pending
            ):
                return False
        if state.request_id == "http" and flow.request.is_http2:
            if flow.metadata.get("first_text_http2_cancellable"):
                proxyserver = ctx.master.addons.get("proxyserver")
                if flow.client_conn.id not in proxyserver.connections:
                    return False
                if check_only:
                    return True
                try:
                    proxyserver.inject_event(AbortFirstTextStream(flow, None))
                    return True
                except ValueError:
                    return False
            return False
        return self._close_http1_client(flow, check_only=check_only)

    def _close_http1_client(self, flow, *, check_only=False):
        if flow.request.http_version not in ("HTTP/1.0", "HTTP/1.1"):
            return False
        proxyserver = ctx.master.addons.get("proxyserver")
        handler = proxyserver.connections.get(flow.client_conn.id)
        if handler is None:
            return False
        transport = handler.transports.get(flow.client_conn)
        if transport is None or transport.writer is None or transport.writer.is_closing():
            return False
        if not check_only:
            transport.writer.close()
        return True

    def _inspect_error_payload(self, flow, payload, request_id):
        if is_rate_limit(payload):
            _log("识别到限流或模型容量错误")
            self._report_rate_limit_result(flow, request_id, limited=True, capacity=is_model_capacity_error(payload))
        elif isinstance(payload, dict):
            response = payload.get("response")
            error = payload.get("error") or (response.get("error") if isinstance(response, dict) else None)
            if error or payload.get("type") in {"error", "response.failed", "response.error"}:
                # 只记录错误结构与代码，不输出正文、请求内容或令牌。
                code = error.get("code", "") if isinstance(error, dict) else payload.get("code", "")
                _log(f"未匹配限流错误: type={str(payload.get('type', ''))[:80]} code={str(code)[:80]} fields={','.join(str(k)[:40] for k in payload)[:200]}")

    @staticmethod
    def _codex_turn_ids(raw_metadata):
        if not isinstance(raw_metadata, str):
            return ()
        try:
            metadata = json.loads(raw_metadata)
            return tuple(str(UUID(metadata[key])) for key in ("thread_id", "turn_id"))
        except (ValueError, TypeError, KeyError, AttributeError):
            return ()

    def _report_rate_limit_result(self, flow, request_id, *, limited, capacity=False, http_429=False, retry_after=None):
        token = flow.metadata.get("rate_limit_usage_token", "")
        if not token:
            return
        with self._rate_limit_lock:
            seen = flow.metadata.setdefault("rate_limit_reported", deque(maxlen=256))
            if request_id in seen:
                return
            pending = flow.metadata.get("first_text_pending", {})
            if request_id in pending:
                if pending[request_id] is None or limited:
                    pending[request_id] = (limited, capacity, http_429, retry_after)
                return
            seen.append(request_id)
            if limited:
                turn = (flow.metadata.get("round_robin_http") if request_id == "http"
                        else flow.metadata.get("round_robin_ws", {}).get(request_id))
                binding = self._round_robin_turns.get(turn)
                if binding is not None:
                    accounts = self._round_robin_accounts or {}
                    failed = binding[1]
                    account_id = getattr(flow.request, "headers", {}).get("chatgpt-account-id")
                    failed.update(key for key, auth in accounts.items() if auth[0] == token or auth[1] == account_id)
        if not limited:
            self._report_control_event(f"{ProxyControlMessage.RATE_LIMIT_MISS} {token}")
            return
        turn_ids = ()
        if self._should_use_selected_auth(flow):
            if request_id == "http":
                turn_ids = self._codex_turn_ids(flow.request.headers.get(_CODEX_TURN_METADATA_HEADER))
            else:
                item = next((item for item in flow.metadata.get("first_text_ws_pending", ())
                             if item.key == request_id), None)
                if item is not None:
                    turn_ids = self._codex_turn_ids(item.turn_metadata)
                if not turn_ids:
                    turn = flow.metadata.get("round_robin_ws", {}).get(request_id, ())
                    if len(turn) == 2:
                        turn_ids = turn
        suffix = ("capacity",) if capacity else ("http_429",) if http_429 else ()
        if http_429 and retry_after is not None:
            suffix = (f"http_429:{retry_after}",)
        self._report_control_event(" ".join((ProxyControlMessage.RATE_LIMIT, token, *turn_ids, *suffix)))

    def websocket_start(self, flow: http.HTTPFlow) -> None:
        self._mark_activity()
        self._track_flow(flow)
        _selected_token, _selected_account_id, relay_model = self._get_selected_auth()
        if relay_model:
            self._strip_codex_responses_lite_header(flow)
        return None

    @staticmethod
    def _log_model_request(flow, event, request_id, turn_ids, **details):
        if not turn_ids and request_id == "http":
            _, turn_ids = flow.metadata.get("model_request_trace", ("http", ()))
        thread_id, turn_id = turn_ids or ("-", "-")
        token = flow.metadata.get("rate_limit_usage_token")
        account = sha256(token.encode()).hexdigest()[:12] if token else "-"
        client = getattr(getattr(flow, "client_conn", None), "id", None) or "-"
        server = getattr(getattr(flow, "server_conn", None), "id", None) or "-"
        suffix = "".join(f" {key}={value}" for key, value in details.items())
        _log(f"模型请求链路: event={event} epoch={time.time():.3f} thread={thread_id} turn={turn_id} "
             f"flow={flow.id} request={request_id} client_conn={client} server_conn={server} "
             f"account={account}{suffix}")

    def error(self, flow: http.HTTPFlow) -> None:
        trace = flow.metadata.get("model_request_trace")
        if trace is not None:
            request_id, turn_ids = trace
            error = str(flow.error).lower()
            reason = "other"
            if "server closed connection" in error:
                reason = "server_closed_connection"
            elif "client disconnected" in error:
                reason = "client_disconnected"
            self._log_model_request(flow, "transport_error", request_id, turn_ids, reason=reason)
        self._finish_first_text(flow.id)
        self._token_speed.end(flow.metadata.get("token_speed_key", "http:" + flow.id))
        self._token_speed.end("ws:" + flow.id)
        self._track_flow(flow)
        self._cleanup_flows()
        _log(f"错误: {flow.error}")

    def websocket_end(self, flow: http.HTTPFlow) -> None:
        for item in flow.metadata.get("first_text_ws_pending", ()):
            if item.generates:
                self._log_model_request(flow, "websocket_closed", item.key, self._codex_turn_ids(item.turn_metadata))
        self._finish_first_text(flow.id)
        self._token_speed.end("ws:" + flow.id)
        self._cleanup_flows()

    def done(self) -> None:
        self._stop_event.set()
        for flow_id, request_id in tuple(self._first_text_samples):
            self._finish_first_text(flow_id, request_id)
        self._token_speed.stop()
        if self._websocket_logger is not None and self._log_handler is not None:
            try:
                self._websocket_logger.removeHandler(self._log_handler)
            except Exception:
                pass
            if self._websocket_logger_level is not None:
                self._websocket_logger.setLevel(self._websocket_logger_level)
            self._websocket_logger = None
            self._websocket_logger_level = None
        if self._log_handler is not None:
            self._log_handler = None
        _log("代理插件退出")

addons = [ProxyLoggerAddon()]
