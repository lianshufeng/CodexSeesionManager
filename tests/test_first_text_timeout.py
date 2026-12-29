import asyncio
import base64
import contextlib
import hashlib
import json
import os
import queue
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import zlib
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from io import StringIO
from uuid import uuid4

import h2.config
import h2.connection
import h2.events
import websocket
from mitmproxy import http
from wsproto.connection import Connection, ConnectionType
from wsproto.events import CloseConnection, TextMessage
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from app.models import (CredentialType, FIRST_TEXT_TIMEOUT_SECONDS, PROXY_ACK_NO, PROXY_ACK_OK,
                        QUOTA_WARMUP_ORIGINATOR, ProxyControlMessage, ProxyKillReason)
from app.services.app_config_service import AppConfig, AppConfigService
from app.services.auth_cooldown_service import AuthCooldownService
from app.services.auth_sync_service import AuthFileRow, AuthSyncService
from app.services.proxy_logger_addon import ProxyLoggerAddon
from app.ui.proxy_window import ProxyWindow


def event(kind, **values):
    return ("data: " + json.dumps({"type": kind, **values}) + "\n\n").encode()


def tls_server_context(directory):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.now(timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
            .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False)
            .serial_number(x509.random_serial_number()).not_valid_before(now - timedelta(minutes=1))
            .not_valid_after(now + timedelta(hours=1)).sign(key, hashes.SHA256()))
    pem = directory / "upstream.pem"
    pem.write_bytes(cert.public_bytes(serialization.Encoding.PEM) + key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(pem)
    return context


class MockResponses(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def handle(self):
        with contextlib.suppress(ConnectionError):
            super().handle()

    def do_GET(self):
        token = self.headers.get("Authorization")
        if self.path.startswith("/backend-api/wham/usage"):
            self.server.used.put((self.path, token, self.headers.get("ChatGPT-Account-ID")))
            body = b'{"rate_limit":{"primary_window":{"used_percent":20}}}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.server.used.put((self.path, token))
        websocket_key = self.headers["Sec-WebSocket-Key"]
        accept = hashlib.sha1((websocket_key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()
        self.send_response(101)
        self.send_header("Upgrade", "websocket")
        self.send_header("Connection", "Upgrade")
        self.send_header("Sec-WebSocket-Accept", base64.b64encode(accept).decode())
        self.end_headers()
        connection = Connection(ConnectionType.SERVER)

        def send(kind, **values):
            self.connection.sendall(connection.send(TextMessage(data=json.dumps({"type": kind, **values}))))

        requests = []
        for index in range(2):
            while not requests:
                data = self.connection.recv(65536)
                if not data:
                    return
                connection.receive_data(data)
                for message in connection.events():
                    if isinstance(message, CloseConnection):
                        return
                    if isinstance(message, TextMessage) and message.message_finished:
                        requests.append(message)
            requests.pop(0)
            response_id = f"response-{index}"
            if self.path.endswith("/progress-stall") and token == "Bearer token-a":
                self.server.release.wait(35)
            opening = "response.in_progress" if token == "Bearer token-c" else "response.created"
            send(opening, response={"id": response_id})
            if self.path.endswith("/overlap") and index == 0:
                continue
            if index == 1 and token == "Bearer token-a":
                if self.path.endswith("/overlap"):
                    send("response.completed", response={"id": "response-0"})
                    send("response.completed", response={"id": "response-0"})
                self.server.release.wait(FIRST_TEXT_TIMEOUT_SECONDS + 5)
            send("response.output_text.delta", response_id=response_id, delta="ok")
            send("response.completed", response={"id": response_id})

    def do_POST(self):
        token = self.headers.get("Authorization")
        self.server.used.put((self.path, token))
        self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if self.path.endswith("/late-created") and token == "Bearer token-b":
            self.server.release.wait(FIRST_TEXT_TIMEOUT_SECONDS + 1)
        if self.path.endswith("/progress-stall") and token in ("Bearer token-a", "Bearer token-b"):
            self.server.release.wait(55)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Transfer-Encoding", "chunked")
        self.send_header("Content-Encoding", "gzip")
        self.end_headers()

        compressor = zlib.compressobj(wbits=31)

        def chunk(data, flush=zlib.Z_SYNC_FLUSH):
            compressed = compressor.compress(data) + compressor.flush(flush)
            self.wfile.write(f"{len(compressed):x}\r\n".encode() + compressed + b"\r\n")
            self.wfile.flush()

        # 所有流都先发创建事件。测试释放正常流后，检查它能否在超时流被取消后完成。
        with contextlib.suppress(OSError):
            if self.path == "/v1/responses":
                response = {"id": "resp-local", "status": "completed", "output": [], "usage": {
                    "input_tokens": 1, "input_tokens_details": {"cached_tokens": 0},
                    "output_tokens": 1, "output_tokens_details": {"reasoning_tokens": 0}, "total_tokens": 2,
                }}
                item = {"type": "message", "role": "assistant", "id": "msg-local", "status": "completed",
                        "content": [{"type": "output_text", "text": "OK", "annotations": []}]}
                chunk(event("response.created", response={"id": "resp-local"}))
                if token == "Bearer token-a":
                    self.server.release.wait(FIRST_TEXT_TIMEOUT_SECONDS + 5)
                chunk(event("response.output_item.added", item=item)
                      + event("response.output_text.delta", delta="OK", item_id="msg-local")
                      + event("response.output_item.done", item=item)
                      + event("response.completed", response=response), zlib.Z_FINISH)
                self.wfile.write(b"0\r\n\r\n")
                return
            chunk(event("response.created"))
            if self.path.endswith("/hold"):
                self.server.release.wait(3 * FIRST_TEXT_TIMEOUT_SECONDS + 10)
            elif self.path.endswith("/slow") and token == "Bearer token-a":
                self.server.release.wait(FIRST_TEXT_TIMEOUT_SECONDS + 5)
            chunk(event("response.output_text.delta", delta="ok") + event("response.completed"), zlib.Z_FINISH)
            self.wfile.write(b"0\r\n\r\n")


class FirstTextProxyAcceptance(unittest.TestCase):
    def test_isolated_load_mark_follows_actual_model_auth(self):
        with tempfile.TemporaryDirectory() as directory, contextlib.ExitStack() as stack:
            path = Path(directory)
            rows = [AuthFileRow(f"account-{key}", f"refresh-{key}", "", access_token=f"token-{key}")
                    for key in ("a", "b")]
            for row in rows:
                (path / f"{row.account_id}.json").write_text(json.dumps({"tokens": {
                    "access_token": row.access_token, "refresh_token": row.refresh_token,
                }}), encoding="utf-8")

            window = ProxyWindow.__new__(ProxyWindow)
            window._closing = False
            window._ui_queue = queue.Queue()
            window._auto_load_lock = threading.Lock()
            window._auto_load_control_stop = threading.Event()
            window._auto_load_enabled = True
            window._active_credential_type = CredentialType.CODEX_AUTH
            window._auto_load_target_refresh_token = "refresh-a"
            window._auto_load_target_access_token = "token-a"
            window._auto_load_target_account_id = "account-a"
            window._proxy_kill_pending_reason = ProxyKillReason.NONE
            window._first_text_timeout_enabled = False
            window._last_model_refresh_token = ""
            window._expected_retry_quota_drops = {}
            window._traffic_refresh_pending = False
            window.refresh_auth_files = Mock()
            window._update_proxy_kill_pending_for_used_token = Mock()
            window._on_proxy_traffic_update = Mock()
            window.auth_sync_service = AuthSyncService(source_path=path / "current.json", target_dir=path)
            port = window._start_auto_load_control_server()
            stack.callback(window._auto_load_control_socket.close)
            stack.callback(window._auto_load_control_stop.set)
            stack.enter_context(patch.dict(os.environ, {"AUTOLOAD_CONTROL_PORT": str(port)}))
            addon = ProxyLoggerAddon()
            addon._start_first_text = Mock()

            def send_http(payload, *, method="POST", route="/responses", headers=None, host="localhost"):
                request = http.Request.make(method, "https://" + host + route, json.dumps(payload),
                                            {"Authorization": "Bearer token-b", **(headers or {})})
                flow = SimpleNamespace(id=str(uuid4()), request=request, metadata={})
                addon.request(flow)
                return flow

            def marks():
                # AUTH 回复前，控制服务已将之前收到的事件投递到 UI 队列。
                addon._get_selected_auth()
                while not window._ui_queue.empty():
                    window._ui_queue.get_nowait()()
                target = window._get_auto_load_target_refresh_token()
                return tuple(window._format_auth_load_mark(row, target) for row in rows)

            send_http({})
            self.assertEqual(marks(), ("●", ""))

            window._first_text_timeout_enabled = True
            addon._take_progress_backup = Mock(return_value=("token-b", "account-b"))
            turn = json.dumps({"thread_id": str(uuid4()), "turn_id": str(uuid4())})
            retry = send_http({"stream": True}, headers={"x-codex-turn-metadata": turn})
            self.assertEqual(retry.request.headers["Authorization"], "Bearer token-b")
            self.assertEqual(marks(), ("●", "※"))
            window.refresh_auth_files.assert_called()
            traffic = {row.refresh_token: row.traffic for row in window.auth_sync_service.list_auth_rows()}
            self.assertEqual(traffic, {"refresh-a": 1, "refresh-b": 1})
            self.assertIn("refresh-b", window._expected_retry_quota_drops)

            send_http({}, method="GET", route="/accounts/check")
            send_http({}, method="GET", route="/wham/usage")
            send_http({}, headers={"originator": QUOTA_WARMUP_ORIGINATOR})
            send_http({"generate": False})
            ws = send_http({}, method="GET", headers={"upgrade": "websocket"})
            addon._first_text_websocket_request(ws, '{"type":"response.create","generate":false}', time.monotonic())
            self.assertEqual(marks(), ("●", "※"))
            addon._first_text_websocket_request(ws, '{"type":"response.create"}', time.monotonic())
            self.assertEqual(marks(), ("●", ""))

            window._set_auto_load_target("refresh-b", "token-b", "account-b")
            send_http({})
            self.assertEqual(marks(), ("", "●"))
            addon._first_text_websocket_request(ws, '{"type":"response.create"}', time.monotonic(), "token-b")
            self.assertEqual(marks(), ("※", "●"))

            window.auth_sync_service.set_auth_disabled("refresh-b", True)
            disabled = send_http({})
            self.assertEqual(disabled.response.status_code, 403)
            (path / "current.json").write_bytes((path / "account-a.json").read_bytes())
            window._auto_load_enabled = False
            manual = send_http({}, host="chatgpt.com")
            self.assertEqual(manual.request.headers["Authorization"], "Bearer token-a")
            old = send_http({}, method="GET", host="chatgpt.com", headers={"upgrade": "websocket"})
            old.metadata["rate_limit_usage_token"] = "stale-token"
            addon._close_http1_client = Mock(return_value=True)
            self.assertTrue(addon._first_text_websocket_request(
                old, '{"type":"response.create"}', time.monotonic(), "token-a",
            ))
            addon._close_http1_client.assert_called_once_with(old)
            external = send_http({}, headers={"Authorization": "Bearer external"})
            self.assertEqual(external.request.headers["Authorization"], "Bearer external")

    def test_retry_quota_drop_is_exempt_once_and_ordinary_mismatches_are_detected(self):
        window = ProxyWindow.__new__(ProxyWindow)
        window._auto_load_lock = threading.Lock()
        window._auto_load_enabled = True
        window._auto_load_target_refresh_token = "refresh-a"
        window._auto_load_target_access_token = "token-a"
        window._auto_load_target_selected_at = time.monotonic() - 20
        window._quota_priority_by_refresh_token = {}
        window._expected_retry_quota_drops = {}
        window._clear_proxy_kill_pending()
        window.auth_sync_service = Mock()
        window.auth_sync_service.record_traffic_by_access_token.side_effect = {
            "token-b": "refresh-b", "token-c": "refresh-c",
        }.get
        window._schedule_refresh_traffic = Mock()
        window._update_quota_drop_state({"refresh-a": "90%, 90%", "refresh-b": "80%, 80%", "refresh-c": "70%, 70%"})

        window._on_auto_load_access_token_used("token-b", ProxyControlMessage.TURN_RETRY)
        window.auth_sync_service.record_traffic_by_access_token.assert_called_once_with("token-b")
        window._update_quota_drop_state({"refresh-b": "80%, 80%"})
        self.assertIn("refresh-b", window._expected_retry_quota_drops)
        window._update_quota_drop_state({"refresh-b": "79%, 80%"})
        self.assertFalse(window._proxy_kill_pending)
        self.assertNotIn("refresh-b", window._expected_retry_quota_drops)
        self.assertEqual(window._quota_priority_by_refresh_token["refresh-b"], 79.0)

        window._update_quota_drop_state({"refresh-b": "78%, 80%"})
        self.assertEqual(window._proxy_kill_pending_reason, ProxyKillReason.QUOTA_DROP)
        self.assertEqual(window._proxy_kill_pending_used_access_token, "refresh-b")
        window._clear_proxy_kill_pending()

        window._on_auto_load_access_token_used("token-b", ProxyControlMessage.TURN_RETRY)
        window._on_auto_load_access_token_used("token-c", ProxyControlMessage.DISCOVERY)
        window._update_quota_drop_state({"refresh-b": "77%, 80%", "refresh-c": "69%, 70%"})
        self.assertEqual(window._proxy_kill_pending_reason, ProxyKillReason.QUOTA_DROP)
        self.assertEqual(window._proxy_kill_pending_used_access_token, "refresh-c")
        window._clear_proxy_kill_pending()

        window._on_auto_load_access_token_used("token-b", ProxyControlMessage.TURN_RETRY)
        window._on_auto_load_access_token_used("token-b")
        window._update_quota_drop_state({"refresh-b": "76%, 80%"})
        self.assertEqual(window._proxy_kill_pending_reason, ProxyKillReason.TOKEN_MISMATCH)
        self.assertEqual(window._proxy_kill_pending_used_access_token, "token-b")
        window._clear_proxy_kill_pending()

        window._on_auto_load_access_token_used("token-b", ProxyControlMessage.TURN_RETRY)
        window._expected_retry_quota_drops["refresh-b"] = time.monotonic() - 1
        window._update_quota_drop_state({"refresh-b": "75%, 80%"})
        self.assertEqual(window._proxy_kill_pending_reason, ProxyKillReason.QUOTA_DROP)
        window._clear_proxy_kill_pending()

        window._auto_load_target_refresh_token = "refresh-b"
        window._auto_load_target_access_token = "token-b"
        window._update_quota_drop_state({"refresh-c": "68%, 70%"})
        self.assertEqual(window._proxy_kill_pending_used_access_token, "refresh-c")
        window._on_auto_load_access_token_used("token-b", ProxyControlMessage.TURN_RETRY)
        window._update_quota_drop_state({"refresh-b": "74%, 80%"})
        self.assertFalse(window._proxy_kill_pending)

    def test_isolated_proxy_switches_account_and_preserves_other_stream(self):
        with tempfile.TemporaryDirectory() as temp, contextlib.ExitStack() as stack:
            directory = Path(temp)
            upstream = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), MockResponses))
            upstream.release = threading.Event()
            upstream.used = queue.Queue()
            upstream.socket = tls_server_context(directory).wrap_socket(upstream.socket, server_side=True)
            threading.Thread(target=upstream.serve_forever, daemon=True).start()
            stack.callback(upstream.shutdown)
            stack.callback(upstream.release.set)
            codex = os.environ.get("CODEX_FIRST_TEXT_TEST_CLI")
            if codex:
                cli_upstream = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), MockResponses))
                cli_upstream.release = threading.Event()
                cli_upstream.used = queue.Queue()
                threading.Thread(target=cli_upstream.serve_forever, daemon=True).start()
                stack.callback(cli_upstream.shutdown)
                stack.callback(cli_upstream.release.set)
                with socket.socket() as listener:
                    listener.bind(("127.0.0.1", 0))
                    cli_port = listener.getsockname()[1]
                codex_proxy_args = ["--mode", f"reverse:http://127.0.0.1:{cli_upstream.server_port}@{cli_port}"]
            else:
                codex_proxy_args = []

            window = ProxyWindow.__new__(ProxyWindow)
            window._closing = False
            window._ui_queue = queue.Queue()
            window._auto_load_lock = threading.Lock()
            window._auto_load_control_stop = threading.Event()
            window._auto_load_enabled = False
            window._active_credential_type = CredentialType.CODEX_AUTH
            window._auto_load_target_refresh_token = "refresh-a"
            window._auto_load_target_access_token = "token-a"
            window._auto_load_target_account_id = "account-a"
            window._proxy_kill_pending_reason = ProxyKillReason.NONE
            window._first_text_timeout_enabled = False
            window._first_text_delays = {}
            window._auth_rows_by_item = {}
            window.quota_recovery_service = Mock()
            clock = [0]
            window._auth_cooldown = AuthCooldownService(clock=lambda: clock[0])
            rows = [AuthFileRow("account-a", "refresh-a", "", quota="90%, 90%", access_token="token-a"),
                    AuthFileRow("account-b", "refresh-b", "", quota="50%, 50%", access_token="token-b"),
                    AuthFileRow("account-c", "refresh-c", "", quota="10%, 10%", access_token="token-c")]
            window.auth_sync_service = SimpleNamespace(list_auth_rows=lambda: rows, get_current_access_auth=lambda: ("", ""))
            window.quota_warmup_var = SimpleNamespace(get=lambda: False)
            window.refresh_auth_files = Mock()
            window._on_auto_load_access_token_used = Mock()
            window._on_model_auth_used = Mock()
            window._update_traffic_status = Mock()
            window._sync_proxy_kill_pending_with_target = Mock()
            window._consume_manual_proxy_kill_pending = Mock(return_value=False)
            window._consume_proxy_kill_pending = Mock(return_value=False)
            control_port = window._start_auto_load_control_server()
            stack.callback(window._auto_load_control_socket.close)
            stack.callback(window._auto_load_control_stop.set)

            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                proxy_port = listener.getsockname()[1]
            log_path = directory / "proxy.log"
            log = stack.enter_context(log_path.open("wb"))
            root = Path(__file__).resolve().parents[1]
            proc = subprocess.Popen(
                [sys.executable, "-X", "utf8", "-B", str(root / "mitmdump_entry.py"),
                 "--listen-host", "127.0.0.1", "--listen-port", str(proxy_port), "--mode", "regular", "--ssl-insecure",
                 "--set", "connection_strategy=lazy", "--set", "upstream_cert=false",
                 "--set", f"confdir={directory / 'mitm'}", "-s", str(root / "app/services/proxy_logger_addon.py"),
                 *codex_proxy_args],
                cwd=root, stdout=log, stderr=subprocess.STDOUT,
                env={**os.environ, "AUTOLOAD_CONTROL_PORT": str(control_port),
                     "CODEX_TOKEN_LEDGER_PATH": str(directory / "ledger.sqlite3")},
            )

            def stop_proxy():
                if proc.poll() is None:
                    proc.terminate()
                proc.wait(timeout=10)

            stack.callback(stop_proxy)
            deadline = time.monotonic() + 12
            while True:
                try:
                    client = socket.create_connection(("127.0.0.1", proxy_port), timeout=1)
                    break
                except OSError:
                    if proc.poll() is not None or time.monotonic() > deadline:
                        self.fail(log_path.read_text(encoding="utf-8", errors="replace"))
                    time.sleep(0.1)
            stack.enter_context(client)
            origin = f"127.0.0.1:{upstream.server_port}"
            client.sendall(f"CONNECT {origin} HTTP/1.1\r\nHost: {origin}\r\n\r\n".encode())
            response = bytearray()
            while not response.endswith(b"\r\n\r\n"):
                byte = client.recv(1)
                self.assertTrue(byte)
                response.extend(byte)
            self.assertIn(b" 200 ", response)
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            tls.check_hostname = False
            tls.verify_mode = ssl.CERT_NONE
            tls.set_alpn_protocols(["h2"])
            peer = stack.enter_context(tls.wrap_socket(client, server_hostname="localhost"))
            self.assertEqual(peer.selected_alpn_protocol(), "h2")
            peer.settimeout(0.1)
            h2_client = h2.connection.H2Connection(config=h2.config.H2Configuration(client_side=True))
            h2_client.initiate_connection()
            peer.sendall(h2_client.data_to_send())

            def send(stream_id, path, token, turn_metadata=None):
                body = b'{"stream":true,"model":"test-model"}'
                metadata = [("x-codex-turn-metadata", turn_metadata)] if turn_metadata else []
                h2_client.send_headers(stream_id, [
                    (":method", "POST"), (":scheme", "https"), (":authority", origin),
                    (":path", path), ("authorization", "Bearer " + token),
                    ("content-type", "application/json"), ("content-length", str(len(body))),
                    *metadata,
                ])
                h2_client.send_data(stream_id, body, end_stream=True)
                peer.sendall(h2_client.data_to_send())

            def collect(predicate, timeout):
                received = []
                deadline = time.monotonic() + timeout
                while time.monotonic() < deadline:
                    while not window._ui_queue.empty():
                        window._ui_queue.get_nowait()()
                    try:
                        data = peer.recv(65536)
                    except TimeoutError:
                        continue
                    self.assertTrue(data, "代理关闭了整条 HTTP/2 连接")
                    for received_event in h2_client.receive_data(data):
                        received.append(received_event)
                        if isinstance(received_event, h2.events.DataReceived):
                            h2_client.acknowledge_received_data(received_event.flow_controlled_length,
                                                                received_event.stream_id)
                    outgoing = h2_client.data_to_send()
                    if outgoing:
                        peer.sendall(outgoing)
                    if predicate(received):
                        return received
                self.fail(f"未收到预期的 HTTP/2 事件。{received!r}\n{log_path.read_text(encoding='utf-8', errors='replace')}")

            def has(events, kind, stream_id):
                return any(isinstance(entry, kind) and getattr(entry, "stream_id", None) == stream_id
                           for entry in events)

            send(1, "/responses/hold", "token-c")
            collect(lambda events: has(events, h2.events.DataReceived, 1), 5)
            self.assertEqual(upstream.used.get(timeout=1), ("/responses/hold", "Bearer token-c"))
            window._auto_load_enabled = True
            window._first_text_timeout_enabled = True
            send(3, "/responses/slow", "original-token")
            collect(lambda events: has(events, h2.events.DataReceived, 3), 5)
            self.assertEqual(upstream.used.get(timeout=1), ("/responses/slow", "Bearer token-a"))
            send(5, "/responses/slow", "original-token")
            collect(lambda events: has(events, h2.events.DataReceived, 5), 5)
            self.assertEqual(upstream.used.get(timeout=1), ("/responses/slow", "Bearer token-a"))
            collect(lambda events: all(has(events, h2.events.StreamReset, stream_id) for stream_id in (3, 5)),
                    FIRST_TEXT_TIMEOUT_SECONDS + 4)
            self.assertEqual(window._auto_load_target_access_token, "token-b")
            self.assertEqual(window._first_text_delays["account-a"][1], "超时")
            self.assertEqual(window._auth_cooldown.remaining("account-a"), 60)
            self.assertEqual(window._auth_cooldown.remaining("account-b"), 0)
            send(7, "/responses/slow", "original-token")
            collect(lambda events: has(events, h2.events.StreamEnded, 7), 5)
            self.assertEqual(upstream.used.get(timeout=1), ("/responses/slow", "Bearer token-b"))
            clock[0] = 61
            turn_without_backup = json.dumps({"thread_id": str(uuid4()), "turn_id": str(uuid4())})
            send(9, "/responses/late-created", "original-token", turn_without_backup)
            self.assertEqual(upstream.used.get(timeout=3), ("/responses/late-created", "Bearer token-b"))
            received = collect(lambda events: has(events, h2.events.StreamEnded, 9), FIRST_TEXT_TIMEOUT_SECONDS + 4)
            self.assertFalse(has(received, h2.events.StreamReset, 9))
            self.assertEqual(window._auth_cooldown.remaining("account-b"), 0)
            self.assertIn("等待模型响应进度", log_path.read_text(encoding="utf-8", errors="replace"))

            window._set_first_text_delay("account-c", time.monotonic(), "0.50 秒", 0.5)
            turn_a, turn_b = [json.dumps({"thread_id": str(uuid4()), "turn_id": str(uuid4())}) for _ in range(2)]
            started = time.monotonic()
            window._set_auto_load_target("refresh-a", "token-a", "account-a")
            send(11, "/responses/progress-stall", "original-token", turn_a)
            self.assertEqual(upstream.used.get(timeout=3), ("/responses/progress-stall", "Bearer token-a"))
            window._set_auto_load_target("refresh-b", "token-b", "account-b")
            send(13, "/responses/progress-stall", "original-token", turn_b)
            self.assertEqual(upstream.used.get(timeout=3), ("/responses/progress-stall", "Bearer token-b"))
            received = collect(lambda events: all(has(events, h2.events.StreamReset, stream_id) for stream_id in (11, 13)),
                               FIRST_TEXT_TIMEOUT_SECONDS + 4)
            self.assertFalse(has(received, h2.events.StreamReset, 1))
            regular_target = window._get_auto_load_target_access_token()
            send(15, "/responses/progress-stall", "original-token", turn_a)
            send(17, "/responses/progress-stall", "original-token", turn_b)
            self.assertEqual([upstream.used.get(timeout=3) for _ in range(2)],
                             [("/responses/progress-stall", "Bearer token-c")] * 2)
            collect(lambda events: all(has(events, h2.events.StreamEnded, stream_id) for stream_id in (15, 17)), 4)
            self.assertLess(time.monotonic() - started, 15)
            self.assertEqual(window._get_auto_load_target_access_token(), regular_target)
            self.assertEqual(window._auth_cooldown.remaining("account-a"), 0)
            self.assertEqual(window._auth_cooldown.remaining("account-b"), 0)
            self.assertEqual(window._first_text_delays["account-a"][1], "超时")
            send(19, "/responses/fast", "original-token", turn_a)
            self.assertEqual(upstream.used.get(timeout=3), ("/responses/fast", "Bearer " + regular_target))
            collect(lambda events: has(events, h2.events.StreamEnded, 19), 4)
            self.assertIn(unittest.mock.call("token-c", ProxyControlMessage.TURN_RETRY),
                          window._on_auto_load_access_token_used.call_args_list)

            window._on_auth_rate_limit("token-b")
            self.assertEqual(window._auth_cooldown.remaining("account-b"), 60)
            self.assertEqual(window._auto_load_target_access_token, "token-a")
            upstream.release.set()
            collect(lambda events: has(events, h2.events.StreamEnded, 1), 5)

            upstream.release.clear()
            ws_options = {
                "http_proxy_host": "127.0.0.1", "http_proxy_port": proxy_port,
                "http_no_proxy": ["nevermatch.invalid"], "timeout": 3,
                "sslopt": {"cert_reqs": ssl.CERT_NONE, "check_hostname": False},
                "header": ["Authorization: Bearer original-token"],
            }

            def connect_websocket(path, turn_metadata=None):
                options = dict(ws_options)
                if turn_metadata:
                    options["header"] = [*options["header"], "X-Codex-Turn-Metadata: " + turn_metadata]
                ws = websocket.create_connection(f"wss://{origin}{path}", **options)
                stack.callback(ws.shutdown)
                ws.settimeout(0.1)
                return ws

            def receive_websocket(ws, terminal, timeout):
                deadline = time.monotonic() + timeout
                while time.monotonic() < deadline:
                    while not window._ui_queue.empty():
                        window._ui_queue.get_nowait()()
                    try:
                        if json.loads(ws.recv()).get("type") == terminal:
                            return
                    except websocket.WebSocketTimeoutException:
                        continue
                self.fail(f"未收到 WebSocket 事件 {terminal}。\n{log_path.read_text(encoding='utf-8', errors='replace')}")

            ws = connect_websocket("/responses/overlap")
            self.assertEqual(upstream.used.get(timeout=1), ("/responses/overlap", "Bearer token-a"))
            ws.send('{"type":"response.create","generate":false}')
            ws.send('{"type":"response.create"}')
            with self.assertRaises(websocket.WebSocketConnectionClosedException):
                receive_websocket(ws, "unexpected", FIRST_TEXT_TIMEOUT_SECONDS + 4)
            self.assertEqual(window._auth_cooldown.remaining("account-a"), 180)
            self.assertEqual(window._auto_load_target_access_token, "token-c")
            self.assertEqual(window._auth_cooldown.remaining("account-c"), 0)
            ws = connect_websocket("/responses/ws")
            self.assertEqual(upstream.used.get(timeout=1), ("/responses/ws", "Bearer token-c"))
            ws.send('{"type":"response.create"}')
            receive_websocket(ws, "response.completed", 3)

            window._set_auto_load_target("refresh-b", "token-b", "account-b")
            old_ws = connect_websocket("/responses/ws")
            self.assertEqual(upstream.used.get(timeout=1), ("/responses/ws", "Bearer token-b"))
            window._set_auto_load_target("refresh-c", "token-c", "account-c")
            window._consume_proxy_kill_pending.return_value = hashlib.sha256(b"token-b").hexdigest()
            window._record_proxy_kill_result = Mock()
            ws.ping()
            with self.assertRaises((websocket.WebSocketConnectionClosedException, ConnectionResetError)):
                receive_websocket(old_ws, "unexpected", 5)
            window._consume_proxy_kill_pending.return_value = ""
            ws.send('{"type":"response.create"}')
            receive_websocket(ws, "response.completed", 3)
            window._record_proxy_kill_result.assert_called_with(1)

            window._auth_cooldown = AuthCooldownService()
            window._set_auto_load_target("refresh-a", "token-a", "account-a")
            ws_turn = json.dumps({"thread_id": str(uuid4()), "turn_id": str(uuid4())})
            ws_request = json.dumps({"type": "response.create", "model": "test-model",
                                     "client_metadata": {"x-codex-turn-metadata": ws_turn}})
            started = time.monotonic()
            stalled = connect_websocket("/responses/progress-stall")
            self.assertEqual(upstream.used.get(timeout=3), ("/responses/progress-stall", "Bearer token-a"))
            stalled.send(ws_request)
            with self.assertRaises(websocket.WebSocketConnectionClosedException):
                receive_websocket(stalled, "response.completed", FIRST_TEXT_TIMEOUT_SECONDS + 4)
            retry = connect_websocket("/responses/progress-stall", ws_turn)
            self.assertEqual(upstream.used.get(timeout=3), ("/responses/progress-stall", "Bearer token-c"))
            retry.send(ws_request)
            receive_websocket(retry, "response.completed", 3)
            self.assertLess(time.monotonic() - started, 15)
            self.assertEqual(window._auth_cooldown.remaining("account-a"), 0)

            window._set_auto_load_target("refresh-b", "token-b", "account-b")
            new_turn = json.dumps({"thread_id": json.loads(ws_turn)["thread_id"], "turn_id": str(uuid4())})
            new_request = json.dumps({"type": "response.create", "model": "test-model",
                                      "client_metadata": {"x-codex-turn-metadata": new_turn}})
            retry.send(new_request)
            with self.assertRaises((websocket.WebSocketConnectionClosedException, ConnectionResetError)):
                receive_websocket(retry, "response.completed", 3)
            self.assertIn("旧 WebSocket 授权与负载目标不同", log_path.read_text(encoding="utf-8"))
            reconnected = connect_websocket("/responses/ws", new_turn)
            self.assertEqual(upstream.used.get(timeout=3), ("/responses/ws", "Bearer token-b"))
            reconnected.send(new_request)
            receive_websocket(reconnected, "response.completed", 3)

            quota_path = "/backend-api/wham/usage?source=account-refresh"
            h2_client.send_headers(21, [
                (":method", "GET"), (":scheme", "https"), (":authority", origin), (":path", quota_path),
                ("authorization", "Bearer token-c"), ("chatgpt-account-id", "account-c"),
            ], end_stream=True)
            peer.sendall(h2_client.data_to_send())
            self.assertEqual(upstream.used.get(timeout=3), (quota_path, "Bearer token-c", "account-c"))
            collect(lambda events: has(events, h2.events.StreamEnded, 21), 4)
            self.assertEqual(window._get_auto_load_target_access_token(), "token-b")
            window.quota_recovery_service.observe_model_progress.assert_any_call(
                json.loads(ws_turn)["thread_id"], json.loads(ws_turn)["turn_id"],
                hashlib.sha256(b"token-c").hexdigest()[:12],
            )

            window._set_auto_load_target("refresh-a", "token-a", "account-a")
            window._set_first_text_delay("account-b", time.monotonic(), "0.40 秒", 0.4)
            consecutive_turn = json.dumps({"thread_id": str(uuid4()), "turn_id": str(uuid4())})
            for stream_id, account in ((23, "a"), (25, "b"), (27, "c")):
                send(stream_id, "/responses/progress-stall", "original-token", consecutive_turn)
                self.assertEqual(upstream.used.get(timeout=3), ("/responses/progress-stall", f"Bearer token-{account}"))
                if account != "c":
                    collect(lambda events: has(events, h2.events.StreamReset, stream_id), 40)
                    window._set_auto_load_target("refresh-a", "token-a", "account-a")
                else:
                    received = collect(lambda events: has(events, h2.events.StreamEnded, stream_id), 4)
                    body = b"".join(entry.data for entry in received if isinstance(entry, h2.events.DataReceived)
                                    and entry.stream_id == stream_id)
                    self.assertIn(b"response.output_text.delta", zlib.decompress(body, wbits=31))
            for account in "abc":
                self.assertEqual(window._auth_cooldown.remaining(f"account-{account}"), 0)

            if codex:
                window._auth_cooldown = AuthCooldownService()
                window._set_auto_load_target("refresh-a", "token-a", "account-a")
                codex_home = directory / "codex-home"
                codex_home.mkdir()
                (codex_home / "config.toml").write_text(
                    'model_provider = "local_test"\nmodel = "gpt-6.2-sol"\n'
                    'model_reasoning_effort = "low"\n[model_providers.local_test]\n'
                    f'name = "Local test"\nbase_url = "http://127.0.0.1:{cli_port}/v1"\n'
                    'env_key = "CODEX_TEST_LOCAL_KEY"\nwire_api = "responses"\n'
                    'request_max_retries = 0\nstream_max_retries = 2\nsupports_websockets = false\n',
                    encoding="utf-8",
                )
                output_path = directory / "codex-output.log"
                with output_path.open("wb") as output:
                    cli = subprocess.Popen(
                        [codex, "exec", "--ephemeral", "--skip-git-repo-check", "--json", "Reply with OK."],
                        cwd=directory, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
                        env={**os.environ, "CODEX_HOME": str(codex_home),
                             "CODEX_TEST_LOCAL_KEY": "original-token", "NO_PROXY": "127.0.0.1,localhost"},
                    )
                    try:
                        deadline = time.monotonic() + 25
                        while cli.poll() is None and time.monotonic() < deadline:
                            while not window._ui_queue.empty():
                                window._ui_queue.get_nowait()()
                            time.sleep(0.05)
                    finally:
                        if cli.poll() is None:
                            cli.terminate()
                        cli.wait(timeout=5)
                cli_output = output_path.read_text(encoding="utf-8", errors="replace")
                self.assertEqual(cli.returncode, 0, cli_output)
                self.assertIn('"type":"turn.completed"', cli_output)
                self.assertEqual(list(cli_upstream.used.queue),
                                 [("/v1/responses", "Bearer token-a"), ("/v1/responses", "Bearer token-b")])

            window._set_auto_load_target("refresh-a", "token-a", "account-a")
            disabled_ws = connect_websocket("/responses/disabled-account")
            self.assertEqual(upstream.used.get(timeout=3), ("/responses/disabled-account", "Bearer token-a"))
            rows[0].disabled = True
            window._set_auto_load_target("refresh-b", "token-b", "account-b")
            disabled_ws.send('{"type":"response.create"}')
            with self.assertRaises((websocket.WebSocketConnectionClosedException, ConnectionResetError)):
                receive_websocket(disabled_ws, "response.completed", 3)
            reconnected = connect_websocket("/responses/disabled-account")
            self.assertEqual(upstream.used.get(timeout=3), ("/responses/disabled-account", "Bearer token-b"))
            reconnected.send('{"type":"response.create"}')
            receive_websocket(reconnected, "response.completed", 3)

            rows[0].disabled = False
            window._set_auto_load_target("refresh-a", "token-a", "account-a")
            upstream.release.clear()
            slow = connect_websocket("/responses/disable-timeout")
            self.assertEqual(upstream.used.get(timeout=3), ("/responses/disable-timeout", "Bearer token-a"))
            slow.send('{"type":"response.create"}')
            receive_websocket(slow, "response.completed", 3)
            log_offset = len(log_path.read_text(encoding="utf-8"))
            slow.send('{"type":"response.create"}')
            receive_websocket(slow, "response.created", 3)
            window.first_text_timeout_var = SimpleNamespace(get=lambda: False)
            window._persist_config = Mock()
            window._on_first_text_timeout_toggled()
            self.assertFalse(upstream.release.wait(FIRST_TEXT_TIMEOUT_SECONDS + 0.3))
            upstream.release.set()
            receive_websocket(slow, "response.completed", 3)
            self.assertEqual(window._auth_cooldown.remaining("account-a"), 0)
            self.assertNotIn("模型请求超时", log_path.read_text(encoding="utf-8")[log_offset:])

            window._round_robin = True
            rows[2].disabled = True
            rows[1].quota = "0%, 50%"
            window._auth_cooldown.hit_timeout("account-a", time.monotonic())
            thread = str(uuid4())
            first_turn = json.dumps({"thread_id": thread, "turn_id": str(uuid4())})
            first = connect_websocket("/responses/rotate", first_turn)
            self.assertEqual(upstream.used.get(timeout=3), ("/responses/rotate", "Bearer token-a"))

            def generate(ws, metadata):
                ws.send(json.dumps({"type": "response.create", "client_metadata": {
                    "x-codex-turn-metadata": metadata,
                }}))

            generate(first, first_turn)
            receive_websocket(first, "response.completed", 3)
            rows[1].quota = "50%, 50%"
            second_turn = json.dumps({"thread_id": thread, "turn_id": str(uuid4())})
            generate(first, second_turn)
            with self.assertRaises((websocket.WebSocketConnectionClosedException, ConnectionResetError)):
                receive_websocket(first, "response.completed", 3)
            second = connect_websocket("/responses/rotate", second_turn)
            self.assertEqual(upstream.used.get(timeout=3), ("/responses/rotate", "Bearer token-b"))
            generate(second, second_turn)
            receive_websocket(second, "response.completed", 3)
            generate(second, second_turn)
            receive_websocket(second, "response.completed", 3)

    def test_config_defaults_off_and_persists_toggle(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "config.json"
            path.write_text("{}", encoding="utf-8")
            config = AppConfigService(path)
            self.assertFalse(config.load().first_text_timeout)
            self.assertFalse(config.load().round_robin)
            config.save(AppConfig(first_text_timeout=True, round_robin=True))
            self.assertTrue(config.load().first_text_timeout)
            self.assertTrue(config.load().round_robin)

    def test_no_backup_cools_once_without_authorizing_disconnect(self):
        window = ProxyWindow.__new__(ProxyWindow)
        window._first_text_timeout_enabled = True
        window._first_text_delays = {}
        window._auth_rows_by_item = {}
        window._auto_load_lock = threading.Lock()
        window._auto_load_enabled = True
        window._active_credential_type = CredentialType.CODEX_AUTH
        window._proxy_kill_pending_reason = ProxyKillReason.NONE
        window._auto_load_target_refresh_token = "refresh-a"
        window._auto_load_target_access_token = "token-a"
        window._auto_load_target_account_id = "account-a"
        clock = [10]
        window._auth_cooldown = AuthCooldownService(clock=lambda: clock[0])
        row = AuthFileRow("account-a", "refresh-a", "", quota="90%, 90%", access_token="token-a")
        window.auth_sync_service = SimpleNamespace(list_auth_rows=lambda: [row])
        window.refresh_auth_files = Mock()
        window._clear_proxy_kill_pending = Mock()
        self.assertEqual(window._on_first_text_timeout("token-a", 1), PROXY_ACK_OK)
        self.assertEqual(window._auth_cooldown.remaining("account-a"), 60)
        self.assertEqual(window._get_auto_load_target_access_token(), "")
        self.assertEqual(window._on_first_text_timeout("token-a", 2), PROXY_ACK_OK)
        self.assertEqual(window._auth_cooldown.remaining("account-a"), 60)
        clock[0] = 71
        self.assertEqual(window._on_first_text_timeout("token-a", 71, "text", 3), PROXY_ACK_OK)
        self.assertEqual(window._auth_cooldown.remaining("account-a"), 0)
        self.assertEqual(window._on_first_text_timeout("token-a", 71, "create", 71), PROXY_ACK_NO)
        self.assertEqual(window._auth_cooldown.remaining("account-a"), 0)
        self.assertEqual(window._on_first_text_timeout("token-a", 71, "text", 71), PROXY_ACK_OK)
        self.assertEqual(window._auth_cooldown.remaining("account-a"), 180)

    def test_automatic_pingpong_preserves_new_account_and_active_old_rounds(self):
        addon = ProxyLoggerAddon()
        digest = hashlib.sha256(b"token-a").hexdigest()
        addon._send_control_message = Mock(return_value=digest)
        addon._report_control_event = Mock()
        addon._reset_flow_tcp_connection = Mock(return_value=True)

        def flow(name, token, pending=()):
            return SimpleNamespace(id=name, live=True, websocket=object(), client_conn=object(),
                                   request=SimpleNamespace(path="/responses"), metadata={
                                       "rate_limit_usage_token": token, "first_text_ws_pending": pending,
                                   })

        old_idle = flow("old-idle", "token-a")
        old_active = flow("old-active", "token-a", [object()])
        new_active = flow("new-active", "token-b", [object()])
        new_idle = flow("new-idle", "token-b")
        unrelated = flow("unrelated", "token-c")
        shared = flow("shared", "token-a")
        shared.client_conn = new_active.client_conn
        for current in (old_idle, old_active, new_active, new_idle, unrelated, shared):
            addon._track_flow(current)
        addon.handle_ping_pong_log()
        addon._reset_flow_tcp_connection.assert_called_once_with(old_idle)
        addon._report_control_event.assert_called_once_with("KILL_RESULT 1")

        addon._reset_flow_tcp_connection.reset_mock()
        addon._send_control_message.return_value = "1"
        addon.handle_ping_pong_log()
        addon._reset_flow_tcp_connection.assert_not_called()
        addon._kill_active_flows_with_stats()
        self.assertEqual(addon._reset_flow_tcp_connection.call_count, 6)

    def test_pingpong_scope_resolves_old_account_without_exposing_token(self):
        window = ProxyWindow.__new__(ProxyWindow)
        window._auto_load_lock = threading.Lock()
        window._auto_load_enabled = True
        window._active_credential_type = CredentialType.CODEX_AUTH
        window._auto_load_target_access_token = "token-b"
        window._proxy_kill_pending = True
        window._proxy_kill_next_allowed_at = 0
        row = AuthFileRow("account-a", "refresh-a", "", access_token="token-a")
        window._auth_rows_by_item = {"a": row}
        for reason, value in ((ProxyKillReason.TOKEN_MISMATCH, "token-a"), (ProxyKillReason.QUOTA_DROP, "refresh-a")):
            window._proxy_kill_pending_reason = reason
            window._proxy_kill_pending_used_access_token = value
            window._proxy_kill_attempt_in_flight = False
            window._proxy_kill_next_allowed_at = 0
            self.assertEqual(window._consume_proxy_kill_pending(), hashlib.sha256(b"token-a").hexdigest())


class FirstTextEventAcceptance(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.addon = ProxyLoggerAddon()
        self.addon._report_first_text_delay = AsyncMock()
        self.flow = SimpleNamespace(id="sse", request=SimpleNamespace(path="/responses"),
                                    metadata={"rate_limit_usage_token": "token-a"}, live=True)

    async def asyncSetUp(self):
        self.addon._first_text_loop = asyncio.get_running_loop()

    async def test_round_robin_excludes_failed_accounts_across_recovery(self):
        addon = self.addon
        addon._round_robin_accounts = {key: (f"token-{key}", f"account-{key}") for key in "abc"}
        addon._report_control_event = Mock()
        first = ("thread", "first")
        self.assertEqual(addon._round_robin_auth(first, reserve=True)[0], "token-a")
        self.flow.metadata["round_robin_http"] = first
        self.flow.request.headers = {}
        addon._report_rate_limit_result(self.flow, "http", limited=True, capacity=True)
        self.assertEqual(addon._round_robin_auth(first, reserve=True)[0], "token-b")
        addon._round_robin_recovery["thread"] = ("first", ["a", "b"])
        self.assertEqual(addon._round_robin_auth(("thread", "resume"), reserve=True)[0], "token-c")
        self.assertEqual(addon._round_robin_auth(("thread", "new"), reserve=True)[0], "token-a")

    async def test_target_change_preserves_pending_websocket_round(self):
        addon, flow = self.addon, self.flow
        addon._close_http1_client = Mock(return_value=True)
        started = time.monotonic()
        thread_id = str(uuid4())

        def request_for_new_turn():
            metadata = json.dumps({"thread_id": thread_id, "turn_id": str(uuid4())})
            return json.dumps({"type": "response.create",
                               "client_metadata": {"x-codex-turn-metadata": metadata}})

        addon._first_text_websocket_request(flow, request_for_new_turn(), started, "token-a")
        self.assertFalse(addon._first_text_websocket_request(flow, request_for_new_turn(), started, "token-b"))
        addon._close_http1_client.assert_not_called()
        self.assertEqual(len(flow.metadata["first_text_ws_pending"]), 2)
        addon._finish_first_text(flow.id)

    async def test_websocket_progress_without_created_supersedes_creation_deadline(self):
        addon, flow = self.addon, self.flow
        flow.websocket = object()
        addon._first_text_timeout_enabled = True
        addon._apply_first_text_timeout = AsyncMock()
        started = time.monotonic()
        addon._first_text_websocket_request(flow, '{"type":"response.create"}', started)
        key = (flow.id, "ws:1")
        state = addon._first_text_samples[key]
        addon._observe_websocket_response(flow, {"type": "response.in_progress", "response_id": "new"}, started + 1)
        self.assertEqual(state.created, started + 1)
        addon._first_text_deadline(flow, key, state, started)
        await asyncio.sleep(0)
        addon._apply_first_text_timeout.assert_not_awaited()
        addon._observe_websocket_response(flow, {"type": "response.output_text.delta", "response_id": "new",
                                                "delta": "ok"}, started + 2)
        await asyncio.sleep(0)
        addon._report_first_text_delay.assert_awaited_once_with("token-a", started + 1, 1)
        self.assertFalse(addon._first_text_samples)

    async def test_websocket_first_text_alone_ends_deadline_but_metadata_does_not(self):
        addon, flow = self.addon, self.flow
        flow.websocket = object()
        addon._first_text_timeout_enabled = True
        addon._apply_first_text_timeout = AsyncMock()
        started = time.monotonic()
        addon._first_text_websocket_request(flow, '{"type":"response.create"}', started)
        key = (flow.id, "ws:1")
        state = addon._first_text_samples[key]
        for event_type in ("codex.rate_limits", "codex.response.metadata"):
            addon._observe_websocket_response(flow, {"type": event_type, "response_id": "meta"}, started + 1)
        self.assertIsNone(state.created)
        addon._observe_websocket_response(flow, {"type": "response.output_text.delta", "response_id": "real",
                                                "delta": "ok"}, started + 2)
        addon._first_text_deadline(flow, key, state, started)
        await asyncio.sleep(0)
        addon._apply_first_text_timeout.assert_not_awaited()
        addon._report_first_text_delay.assert_not_awaited()
        self.assertFalse(addon._first_text_samples)

    async def test_unidentified_progress_does_not_claim_a_concurrent_round(self):
        addon, flow = self.addon, self.flow
        flow.websocket = object()
        started = time.monotonic()
        for lane in ("a", "b"):
            addon._first_text_websocket_request(flow, json.dumps({"type": "response.create", "stream_id": lane}), started)
        addon._observe_websocket_response(flow, {"type": "response.in_progress", "response_id": "new"}, started + 1)
        a, b = (addon._first_text_samples[(flow.id, f"ws:{i}")] for i in (1, 2))
        self.assertIsNone(a.created)
        self.assertIsNone(b.created)
        addon._observe_websocket_response(flow, {"type": "response.output_item.added", "response_id": "new",
                                                "stream_id": "b", "item": {"type": "message"}}, started + 2)
        self.assertIsNone(a.created)
        self.assertEqual(b.created, started + 2)

    async def test_sse_disabled_records_real_delay_without_cooling(self):
        addon, flow = self.addon, self.flow
        addon._observe_first_text(flow, {"type": "response.created"}, 10, "http")
        addon._observe_first_text(flow, {"type": "response.output_text.delta", "delta": "ok"}, 17, "http")
        await asyncio.sleep(0)
        addon._report_first_text_delay.assert_awaited_once_with("token-a", 10, 7)
        self.assertFalse(addon._first_text_samples)

    async def test_disabling_cooldown_cancels_active_timer_and_preserves_late_text(self):
        addon, flow = self.addon, self.flow
        addon._first_text_timeout_enabled = True
        addon._apply_first_text_timeout = AsyncMock()
        started = time.monotonic()
        addon._observe_first_text(flow, {"type": "response.created"}, started, "http")
        key = (flow.id, "http")
        state = addon._first_text_samples[key]
        timer = state.timer
        addon._set_first_text_timeout_enabled(False)
        self.assertTrue(timer.cancelled())
        addon._expire_first_text(flow, key, state)
        addon._observe_first_text(flow, {"type": "response.output_text.delta", "delta": "ok"}, started + 12, "http")
        await asyncio.sleep(0)
        addon._apply_first_text_timeout.assert_not_awaited()
        addon._report_first_text_delay.assert_awaited_once()
        token, created, delay = addon._report_first_text_delay.await_args.args
        self.assertEqual((token, created), ("token-a", started))
        self.assertAlmostEqual(delay, 12, places=6)

    async def test_terminal_or_tool_before_deadline_disarms_timeout(self):
        addon, flow = self.addon, self.flow
        addon._first_text_timeout_enabled = True
        addon._apply_first_text_timeout = AsyncMock()
        started = time.monotonic()
        for stop_event in ({"type": "response.cancelled"},
                           {"type": "response.output_item.added", "item": {"type": "function_call"}}):
            flow.metadata.pop("first_text_started", None)
            addon._observe_first_text(flow, {"type": "response.created"}, started, "http")
            key = (flow.id, "http")
            state = addon._first_text_samples[key]
            addon._observe_first_text(flow, stop_event, started + 1, "http")
            addon._expire_first_text(flow, key, state)
            addon._finish_first_text(*key)
        await asyncio.sleep(0)
        addon._apply_first_text_timeout.assert_not_awaited()

    async def test_late_first_text_and_timer_count_only_one_hit(self):
        addon, flow = self.addon, self.flow
        addon._first_text_timeout_enabled = True
        addon._send_control_message = Mock(return_value=PROXY_ACK_OK)
        addon._report_control_event = Mock()
        started = time.monotonic()
        addon._observe_first_text(flow, {"type": "response.created"}, started, "http")
        key = (flow.id, "http")
        state = addon._first_text_samples[key]
        addon._observe_first_text(flow, {"type": "response.output_text.delta", "delta": "ok"},
                                  started + FIRST_TEXT_TIMEOUT_SECONDS, "http")
        addon._expire_first_text(flow, key, state)
        addon._report_rate_limit_result(flow, "http", limited=False)
        await asyncio.wait_for(asyncio.gather(*(
            task for task in asyncio.all_tasks() if task is not asyncio.current_task()
        )), 2)
        addon._send_control_message.assert_called_once()
        addon._report_control_event.assert_not_called()
        self.assertEqual(list(flow.metadata["rate_limit_reported"]), ["http"])

    async def test_websocket_creation_deadline_is_independent_of_older_round(self):
        addon, flow = self.addon, self.flow
        flow.websocket = object()
        addon._first_text_timeout_enabled = True
        addon._apply_first_text_timeout = AsyncMock()
        started = time.monotonic()
        addon._first_text_websocket_request(flow, '{"type":"response.create","generate":false}', started)
        addon._observe_websocket_response(flow, {"type": "response.created", "response_id": "warm"}, started)
        addon._first_text_websocket_request(flow, '{"type":"response.create"}', started)
        key = (flow.id, "ws:2")
        state = addon._first_text_samples[key]
        for _ in range(2):
            addon._observe_websocket_response(flow, {"type": "response.completed", "response_id": "warm"}, started)
        addon._first_text_deadline(flow, key, state, started)
        await asyncio.sleep(0)
        addon._apply_first_text_timeout.assert_not_awaited()
        creation_timer = state.timer
        self.assertIsNotNone(creation_timer)
        addon._observe_websocket_response(flow, {"type": "response.created", "response_id": "new"},
                                          started + FIRST_TEXT_TIMEOUT_SECONDS)
        self.assertTrue(creation_timer.cancelled())
        addon._first_text_deadline(flow, key, state, started, True)
        addon._apply_first_text_timeout.assert_not_awaited()
        addon._expire_first_text(flow, key, state)
        await asyncio.sleep(0)
        addon._apply_first_text_timeout.assert_awaited_once_with(flow, key, state)
        self.assertEqual(state.timeout_phase, "text")
        addon._finish_first_text(*key)

    async def test_no_progress_deadline_disconnects_without_account_cooldown(self):
        addon, flow = self.addon, self.flow
        addon._first_text_timeout_enabled = True
        addon._apply_first_text_timeout = AsyncMock()
        addon._disconnect_first_text = Mock(return_value=True)
        started = time.monotonic()
        key = (flow.id, "http")
        state = addon._start_first_text(flow, "http", started)
        addon._first_text_deadline(flow, key, state, started)
        addon._disconnect_first_text.assert_not_called()
        addon._first_text_deadline(flow, key, state, started, True)
        addon._disconnect_first_text.assert_called_once_with(flow, state)
        addon._apply_first_text_timeout.assert_not_awaited()
        self.assertNotIn(key, addon._first_text_samples)

    async def test_transport_trace_joins_retry_and_abort_without_logging_credentials(self):
        addon, flow = self.addon, self.flow
        addon._first_text_timeout_enabled = True
        addon._disconnect_first_text = Mock(return_value=True)
        addon._token_speed = Mock()
        addon._track_flow = addon._cleanup_flows = Mock()
        turn_ids = (str(uuid4()), str(uuid4()))
        flow.client_conn = SimpleNamespace(id="shared-client")
        flow.server_conn = SimpleNamespace(id="upstream-a")
        flow.metadata["model_request_trace"] = ("http", turn_ids)
        started = time.monotonic()
        state = addon._start_first_text(flow, "http", started)
        output = StringIO()
        with contextlib.redirect_stdout(output):
            addon._log_model_request(flow, "request", "http", turn_ids)
            addon._first_text_deadline(flow, (flow.id, "http"), state, started, True)
            flow.error = "server closed connection"
            addon.error(flow)
            retry = SimpleNamespace(id="retry", client_conn=flow.client_conn,
                                    server_conn=SimpleNamespace(id="upstream-b"),
                                    metadata={"rate_limit_usage_token": "token-b"})
            addon._log_model_request(retry, "request", "http", turn_ids, route="backup")
        lines = [line for line in output.getvalue().splitlines() if "模型请求链路:" in line]
        self.assertEqual(len(lines), 4)
        self.assertTrue(all(f"turn={turn_ids[1]}" in line and "client_conn=shared-client" in line for line in lines))
        self.assertIn("event=local_abort ", lines[1])
        self.assertIn("reason=response_progress_deadline", lines[1])
        self.assertIn("reason=server_closed_connection", lines[2])
        self.assertIn("server_conn=upstream-b", lines[3])
        self.assertIn(hashlib.sha256(b"token-b").hexdigest()[:12], lines[3])
        self.assertNotIn("token-a", output.getvalue())
        self.assertNotIn("token-b", output.getvalue())

    async def test_progress_failover_stops_local_disconnects_when_no_backup_remains(self):
        addon, flow = self.addon, self.flow
        addon._first_text_timeout_enabled = True
        addon._disconnect_first_text = Mock(return_value=True)
        addon._send_control_message = Mock(return_value="{}")
        addon._apply_first_text_timeout = AsyncMock()
        started = time.monotonic()
        state = addon._start_first_text(flow, "http", started, turn_ids=("thread", "turn"))
        key = (flow.id, "http")
        output = StringIO()
        with contextlib.redirect_stdout(output):
            addon._first_text_deadline(flow, key, state, started, True)
            while addon._progress_switch_pending:
                await asyncio.sleep(0.01)
        addon._disconnect_first_text.assert_called_once_with(flow, state, check_only=True)
        addon._apply_first_text_timeout.assert_not_awaited()
        self.assertIn("reason=no_untried_account", output.getvalue())
        self.assertIsNone(state.timer)
        addon._finish_first_text(*key)

    async def test_progress_soft_deadline_keeps_shared_websocket_open(self):
        addon, flow = self.addon, self.flow
        addon._first_text_timeout_enabled = True
        addon._send_control_message = Mock()
        flow.websocket = object()
        metadata = json.dumps({"thread_id": str(uuid4()), "turn_id": str(uuid4())})
        flow.request.headers = {"x-codex-turn-metadata": metadata}
        started = time.monotonic()
        request = json.dumps({"type": "response.create",
                              "client_metadata": {"x-codex-turn-metadata": metadata}})
        addon._first_text_websocket_request(flow, request, started)
        addon._first_text_websocket_request(flow, '{"type":"response.create"}', started)
        key = (flow.id, "ws:1")
        state = addon._first_text_samples[key]
        self.assertTrue(state.turn_ids)
        addon._send_control_message.reset_mock()
        addon._first_text_deadline(flow, key, state, started)
        await asyncio.sleep(0)
        addon._send_control_message.assert_not_called()
        self.assertIn((flow.id, "ws:2"), addon._first_text_samples)
        self.assertAlmostEqual(state.timer.when() - started, 35, delta=0.1)
        addon._finish_first_text(flow.id)

    async def test_shared_websocket_timeout_requests_recovery_for_exact_turn(self):
        addon, flow = self.addon, self.flow
        addon._first_text_timeout_enabled = True
        addon._send_control_message = Mock(return_value="1")
        addon._report_control_event = Mock()
        addon._close_http1_client = Mock()
        started = time.monotonic()
        thread_id, turn_id = str(uuid4()), str(uuid4())
        metadata = json.dumps({"thread_id": thread_id, "turn_id": turn_id})
        addon._first_text_websocket_request(flow, json.dumps({"type": "response.create",
            "client_metadata": {"x-codex-turn-metadata": metadata}}), started)
        addon._first_text_websocket_request(flow, '{"type":"response.create"}', started)
        addon._report_control_event.reset_mock()
        key = (flow.id, "ws:1")
        state = addon._first_text_samples[key]
        state.created = started
        state.timeout_phase = "text"
        flow.metadata["first_text_pending"] = {"ws:1": None}
        await addon._apply_first_text_timeout(flow, key, state)
        addon._close_http1_client.assert_not_called()
        addon._report_control_event.assert_called_once_with(f"FIRST_TEXT_RECOVER token-a {thread_id} {turn_id}")
        self.assertIn((flow.id, "ws:2"), addon._first_text_samples)
        addon._finish_first_text(flow.id)

    async def test_recovery_progress_reports_actual_account_only_once(self):
        addon, flow = self.addon, self.flow
        addon._report_control_event = Mock()
        started = time.monotonic()
        thread_id, turn_id = str(uuid4()), str(uuid4())
        addon._start_first_text(flow, "http", started, turn_ids=(thread_id, turn_id))
        for _ in range(2):
            addon._observe_first_text(flow, {"type": "response.function_call_arguments.delta", "delta": "{}"},
                                      started, "http")
        for _ in range(20):
            if addon._report_control_event.called:
                break
            await asyncio.sleep(0.01)
        account_label = hashlib.sha256(b"token-a").hexdigest()[:12]
        addon._report_control_event.assert_called_once_with(f"MODEL_OUTPUT {thread_id} {turn_id} {account_label}")
        addon._finish_first_text(flow.id)

    async def test_progress_arrival_during_backup_lookup_preserves_request(self):
        addon, flow = self.addon, self.flow
        addon._first_text_timeout_enabled = True
        addon._send_control_message = Mock(return_value='{"access_token":"token-b","account_id":"account-b"}')
        addon._disconnect_first_text = Mock(return_value=True)
        started = time.monotonic()
        key = (flow.id, "http")
        state = addon._start_first_text(flow, "http", started, turn_ids=("thread", "turn"))
        addon._first_text_deadline(flow, key, state, started)
        addon._observe_first_text(flow, {"type": "response.created"}, started + 1, "http")
        while addon._progress_switch_pending:
            await asyncio.sleep(0.01)
        addon._disconnect_first_text.assert_called_once_with(flow, state, check_only=True)
        self.assertIsNone(addon._take_progress_backup(state.turn_ids))
        self.assertIs(addon._first_text_samples[key], state)
        self.assertEqual(state.created, started + 1)
        addon._finish_first_text(flow.id)

    async def test_reenabling_timeout_does_not_restore_old_failover(self):
        addon, flow = self.addon, self.flow
        addon._first_text_timeout_enabled = True
        addon._send_control_message = Mock(return_value='{"access_token":"token-b","account_id":"account-b"}')
        addon._disconnect_first_text = Mock(return_value=True)
        started = time.monotonic()
        key = (flow.id, "http")
        state = addon._start_first_text(flow, "http", started, turn_ids=("thread", "turn"))
        addon._first_text_deadline(flow, key, state, started)
        addon._set_first_text_timeout_enabled(True, started + 1, polled=True)
        while addon._progress_switch_pending:
            await asyncio.sleep(0.01)
        addon._disconnect_first_text.assert_called_once_with(flow, state, check_only=True)
        self.assertIsNone(addon._take_progress_backup(state.turn_ids))

    async def test_progress_deadlines_learn_separately_for_request_size_and_concurrency(self):
        addon, flow = self.addon, self.flow
        request = {"model": "test-model"}
        now = time.monotonic()
        sibling = SimpleNamespace(id="sibling", metadata=flow.metadata)
        for size, concurrent, delay in ((1024, False, 3), (600 * 1024, False, 22),
                                        (600 * 1024, True, 45)):
            for index in range(8):
                started = now - 200 + index
                if concurrent:
                    addon._start_first_text(sibling, "http", started, request, size)
                state = addon._start_first_text(flow, "http", started, request, size)
                self.assertEqual(state.progress_timeout, 35)
                addon._observe_first_text(flow, {"type": "response.created"}, started + delay, "http")
                addon._observe_first_text(flow, {"type": "response.output_text.delta", "delta": "ok"},
                                          started + delay + 1, "http")
                flow.metadata["first_text_started"].clear()
                addon._finish_first_text(sibling.id)
        await asyncio.sleep(0)

        addon._first_text_timeout_enabled = True
        small = addon._start_first_text(flow, "http", now, request, 1024)
        self.assertEqual(small.progress_timeout, 15)
        addon._finish_first_text(flow.id)
        long = addon._start_first_text(flow, "http", now, request, 600 * 1024)
        self.assertEqual(long.progress_timeout, 33)
        addon._first_text_deadline(flow, (flow.id, "http"), long, now)
        self.assertAlmostEqual(long.timer.when() - now, 33, delta=0.1)
        concurrent = addon._start_first_text(sibling, "http", now, request, 600 * 1024)
        self.assertEqual(concurrent.progress_timeout, 60)
        self.assertEqual(long.progress_timeout, 33)
        addon._finish_first_text(flow.id)
        addon._finish_first_text(sibling.id)
        self.assertEqual(addon._start_first_text(flow, "http", now + 1800, request, 1024).progress_timeout, 35)
        addon._finish_first_text(flow.id)


if __name__ == "__main__":
    unittest.main()
