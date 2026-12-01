from __future__ import annotations

import ctypes
import json
import logging
import os
import socket
import sys
import time
from collections import deque
from pathlib import Path
from threading import Event, Lock, Thread
from uuid import UUID

from mitmproxy import http
try:
    from app.models import CredentialType, ProxyControlMessage, PROXY_ACK_OK, PROXY_ACK_YES
except ModuleNotFoundError as exc:
    if exc.name != "app":
        raise
    from models import CredentialType, ProxyControlMessage, PROXY_ACK_OK, PROXY_ACK_YES
try:
    from app.services.response_token_speed_service import ResponseTokenSpeedService
    from app.services.rate_limit_detector import is_rate_limit
    from app.services.response_activity_tracker import RESPONSE_TERMINAL_EVENTS
except ModuleNotFoundError as exc:
    if exc.name != "app":
        raise
    from response_token_speed_service import ResponseTokenSpeedService
    from rate_limit_detector import is_rate_limit
    from response_activity_tracker import RESPONSE_TERMINAL_EVENTS


_RESELECT_EVENT = ProxyControlMessage.RESELECT
_IDLE_TIMEOUT_EVENT = ProxyControlMessage.IDLE_TIMEOUT
_MIB_TCP_STATE_DELETE_TCB = 12
_CODEX_RESPONSES_LITE_HEADER = "x-openai-internal-codex-responses-lite"
_CODEX_TURN_METADATA_HEADER = "x-codex-turn-metadata"
_SELECTED_AUTH_METADATA_KEY = "codex_session_selected_auth_token"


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
        _log("代理运行中")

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

    def _kill_active_flows_with_stats(self, websocket_only: bool = False) -> tuple[int, int, int]:
        self._cleanup_flows()
        with self._flow_lock:
            flows = [
                flow for flow in self._live_flows.values()
                if not websocket_only or getattr(flow, "websocket", None) is not None
            ]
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
        if not self._reset_tcp_connection(local_addr, remote_addr):
            return False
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
                data = conn.recv(4096)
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
        return (
            str(auth.get("access_token") or ""),
            str(auth.get("account_id") or ""),
            str(auth.get("relay_model") or "").strip() if auth.get("credential_type") == CredentialType.RELAY_API else "",
        )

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
        if resp is None or resp.status_code == 101:
            return
        self._remember_rate_limit_flow("http:" + flow.id, flow)
        if resp.status_code == 429:
            self._report_rate_limit_result(flow, "http", limited=True)
        content_type = resp.headers.get("content-type", "").lower()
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

    def _report_access_token_used(self, access_token: str, workspace_discovery: bool = False) -> None:
        port_text = os.environ.get("AUTOLOAD_CONTROL_PORT", "").strip()
        if not port_text:
            return
        try:
            port = int(port_text)
        except ValueError:
            return
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2) as conn:
                suffix = " " + ProxyControlMessage.DISCOVERY if workspace_discovery else ""
                conn.sendall(f"{ProxyControlMessage.USED} {access_token}{suffix}\n".encode("utf-8"))
        except OSError:
            return

    def _report_control_event(self, event_name: str) -> None:
        self._send_control_message(event_name)

    def _send_control_message(self, message: str, read_response: bool = False) -> str:
        port_text = os.environ.get("AUTOLOAD_CONTROL_PORT", "").strip()
        if not port_text:
            return ""
        try:
            port = int(port_text)
        except ValueError:
            return ""
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2) as conn:
                conn.settimeout(0.2)
                conn.sendall(f"{message}\n".encode("utf-8"))
                if not read_response:
                    return ""
                try:
                    data = conn.recv(256)
                except OSError:
                    return ""
        except OSError:
            return ""
        return data.decode("utf-8", errors="ignore").strip()

    def handle_ping_pong_log(self) -> None:
        if self._should_disconnect_on_pingpong():
            killed, _tracked, _reset = self._kill_active_flows_with_stats(websocket_only=True)
            self._report_control_event(f"{ProxyControlMessage.KILL_RESULT} {killed}")
            if killed > 0:
                _log(f"ping/pong 命中，已断开 {killed} 个代理连接")
            else:
                _log("ping/pong 命中，但未找到可断开的代理连接")

    def _should_disconnect_on_pingpong(self) -> bool:
        return self._send_control_message(ProxyControlMessage.PINGPONG, read_response=True) == PROXY_ACK_YES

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
        if relay_model and use_selected_auth:
            self._strip_codex_responses_lite_header(flow)
            self._rewrite_relay_http_model(flow, relay_model)
        selected_auth_replaced = False
        if selected_token and not self._is_account_setup_request(flow):
            selected_auth_replaced = self._rewrite_auth_headers(
                flow,
                selected_token,
                selected_account_id,
            ) and selected_token != original_token
        metadata = getattr(flow, "metadata", None)
        if isinstance(metadata, dict):
            metadata[_SELECTED_AUTH_METADATA_KEY] = selected_token if selected_auth_replaced else ""
        usage_token = selected_token if selected_auth_replaced else original_token
        flow.metadata["rate_limit_usage_token"] = usage_token
        if usage_token:
            self._report_access_token_used(usage_token, self._is_workspace_discovery(flow))
        self._upload_bytes += self._estimate_http_bytes(flow.request.headers, flow.request.raw_content)
        self._report_traffic()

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
        if self._is_account_setup_request(flow):
            path = str(getattr(flow.request, "path", "") or "").split("?", 1)[0]
            if self._is_workspace_settings(flow):
                path = "/accounts/{id}/settings"
            _log(f"账号初始化请求: {flow.request.method} {path} -> {resp.status_code}")
        if streamed:
            self._token_speed.end(
                flow.metadata["token_speed_key"],
                on_complete=lambda: self._report_rate_limit_result(flow, "http", limited=False),
            )
        elif resp.status_code != 101:
            self._report_rate_limit_result(flow, "http", limited=resp.status_code == 429)
            self._token_speed.observe("http:" + flow.id, resp.raw_content or b"", resp.headers.get("content-encoding", "").strip().lower())
            self._token_speed.end("http:" + flow.id)
        self._protect_selected_auth_unauthorized_response(flow)
        self._download_bytes += self._estimate_http_bytes(resp.headers, resp.raw_content)
        self._report_traffic()

    def websocket_message(self, flow: http.HTTPFlow) -> None:
        self._mark_activity()
        self._track_flow(flow)
        _selected_token, _selected_account_id, relay_model = self._get_selected_auth()
        if relay_model and flow.websocket and flow.websocket.messages and flow.websocket.messages[-1].from_client:
            self._rewrite_relay_websocket_model(flow, relay_model)
        if flow.websocket and flow.websocket.messages:
            message = flow.websocket.messages[-1]
            if message.from_client:
                flow.metadata["rate_limit_ws_sequence"] = flow.metadata.get("rate_limit_ws_sequence", 0) + 1
                flow.metadata.pop("rate_limit_ws_response_id", None)
            if not message.from_client:
                try:
                    payload = json.loads(message.content)
                except (ValueError, UnicodeError):
                    payload = None
                response = (payload.get("response") or {}) if isinstance(payload, dict) else {}
                response_id = payload.get("response_id") if isinstance(payload, dict) else None
                response_id = response_id or (response.get("id") if isinstance(response, dict) else None)
                if response_id:
                    flow.metadata["rate_limit_ws_response_id"] = str(response_id)
                response_id = response_id or flow.metadata.get("rate_limit_ws_response_id")
                sequence = flow.metadata.get("rate_limit_ws_sequence", 0)
                request_id = str(response_id or sequence)
                self._inspect_error_payload(flow, payload, request_id)
                tag = payload.get("type") if isinstance(payload, dict) else None
                if sequence and isinstance(tag, str) and tag in RESPONSE_TERMINAL_EVENTS:
                    self._report_rate_limit_result(flow, request_id, limited=False)
                self._token_speed.observe("ws:" + flow.id, message.content)
                self._token_speed.message_end("ws:" + flow.id)
        return None

    def _remember_rate_limit_flow(self, key, flow):
        with self._rate_limit_lock:
            self._rate_limit_flows[key] = flow
            while len(self._rate_limit_flows) > 256:
                self._rate_limit_flows.pop(next(iter(self._rate_limit_flows)))

    def _observe_error_payload(self, key, payload):
        with self._rate_limit_lock:
            flow = self._rate_limit_flows.get(key)
        if flow is not None:
            self._inspect_error_payload(flow, payload, "http")

    def _inspect_error_payload(self, flow, payload, request_id):
        if is_rate_limit(payload):
            _log("识别到限流或模型容量错误")
            self._report_rate_limit_result(flow, request_id, limited=True)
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

    def _websocket_turn_ids(self, flow):
        # 只有识别到限流时才解析客户端请求，避免在代理事件循环里重复解析正常请求。
        content = next((message.content for message in reversed(flow.websocket.messages) if message.from_client), None)
        if content is None:
            return ()
        try:
            request = json.loads(content)
        except (ValueError, UnicodeError):
            return ()
        if not isinstance(request, dict) or request.get("type") != "response.create":
            return ()
        metadata = request.get("client_metadata")
        return self._codex_turn_ids(metadata.get(_CODEX_TURN_METADATA_HEADER)) if isinstance(metadata, dict) else ()

    def _report_rate_limit_result(self, flow, request_id, *, limited):
        token = flow.metadata.get("rate_limit_usage_token", "")
        if not token:
            return
        with self._rate_limit_lock:
            seen = flow.metadata.setdefault("rate_limit_reported", deque(maxlen=256))
            if request_id in seen:
                return
            seen.append(request_id)
        if not limited:
            self._report_control_event(f"{ProxyControlMessage.RATE_LIMIT_MISS} {token}")
            return
        turn_ids = ()
        if self._should_use_selected_auth(flow):
            if request_id == "http":
                turn_ids = self._codex_turn_ids(flow.request.headers.get(_CODEX_TURN_METADATA_HEADER))
            else:
                turn_ids = self._websocket_turn_ids(flow)
        self._report_control_event(" ".join((ProxyControlMessage.RATE_LIMIT, token, *turn_ids)))

    def websocket_start(self, flow: http.HTTPFlow) -> None:
        self._mark_activity()
        self._track_flow(flow)
        _selected_token, _selected_account_id, relay_model = self._get_selected_auth()
        if relay_model:
            self._strip_codex_responses_lite_header(flow)
        return None

    def error(self, flow: http.HTTPFlow) -> None:
        self._token_speed.end(flow.metadata.get("token_speed_key", "http:" + flow.id))
        self._token_speed.end("ws:" + flow.id)
        self._track_flow(flow)
        self._cleanup_flows()
        _log(f"错误: {flow.error}")

    def websocket_end(self, flow: http.HTTPFlow) -> None:
        self._token_speed.end("ws:" + flow.id)
        self._cleanup_flows()

    def done(self) -> None:
        self._stop_event.set()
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
