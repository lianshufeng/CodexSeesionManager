"""仅用回环地址和临时证书验证 HTTPS 二级代理。"""
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import secrets
import ssl
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from app.services.proxy_service import ProxyConfig, ProxyService
from app.services.self_test import _port
from test_first_text_timeout import tls_server_context


class Tunnel(BaseHTTPRequestHandler):
    def do_CONNECT(self):
        if self.path != "localhost:443":
            self.send_error(403)
            return
        self.send_response_only(200)
        self.end_headers()
        # 隧道另一端直接模拟 HTTPS 站点，绝不连接外部目标。
        with self.server.context.wrap_socket(self.connection, server_side=True) as tls:
            tls.settimeout(8)
            with tls.makefile("rb") as stream:
                first = stream.readline(4096)
                if not first:
                    return
                while stream.readline(4096) not in (b"", b"\r\n"):
                    pass
                self.server.requests.append((self.path, first))
                tls.sendall(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok")


class ChainTests(unittest.TestCase):
    def check_keychain(self, directory, proxy, peer):
        def security(*args):
            return subprocess.run(["/usr/bin/security", *args], capture_output=True,
                                  timeout=12, check=True).stdout

        keychain = directory / "isolated.keychain-db"
        password = secrets.token_hex(24)
        security("create-keychain", "-p", password, keychain)
        try:
            security("unlock-keychain", "-p", password, keychain)
            root = proxy.certificate_files()["pem"]
            security("add-certificates", "-k", keychain, root)
            self.assertIn(proxy.certificate_thumbprint().encode(),
                          security("find-certificate", "-a", "-Z", keychain).upper())
            leaf = directory / "leaf.der"
            leaf.write_bytes(peer)
            security("verify-cert", "-L", "-c", leaf, "-r", root, "-p", "ssl", "-s", "localhost")
        finally:
            security("delete-keychain", keychain)

    def test_https_via_second_proxy(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, CODEX_SESSION_DATA_DIR=tmp), \
                ThreadingHTTPServer(("127.0.0.1", 0), Tunnel) as upstream:
            directory = Path(tmp)
            upstream.context = tls_server_context(directory)
            upstream.requests = []
            threading.Thread(target=upstream.serve_forever, daemon=True).start()
            proxy = ProxyService(ProxyConfig(host="127.0.0.1", port=_port(), use_upstream_proxy=True,
                                             upstream_proxy=f"127.0.0.1:{upstream.server_port}"))
            proxy._extra_arguments = lambda: ["--set", f"ssl_verify_upstream_trusted_ca={directory / 'upstream.pem'}"]
            if manager := os.environ.get("CSM_TEST_MANAGER"):
                bundle = Path(manager).parent
                proxy._resolve_mitmdump_command = lambda: [str(bundle / "mitmdump")]
                proxy._proxy_logger_script = lambda: bundle.parent / "Resources/proxy_logger_addon.py"
            try:
                ok, error = proxy.run()
                self.assertTrue(ok, error)
                context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
                context.load_verify_locations(cafile=str(proxy.certificate_files()["pem"]))
                client = http.client.HTTPSConnection("127.0.0.1", proxy.config.port, context=context, timeout=10)
                try:
                    client.set_tunnel("localhost", 443)
                    client.connect()
                    peer = client.sock.getpeercert(binary_form=True)
                    path = "/" + secrets.token_hex(8)
                    client.request("GET", path)
                    self.assertEqual(client.getresponse().read(), b"ok")
                    self.assertEqual(upstream.requests, [("localhost:443", f"GET {path} HTTP/1.1\r\n".encode())])
                    if sys.platform == "darwin" and os.environ.get("CSM_TEST_MANAGER"):
                        self.check_keychain(directory, proxy, peer)
                finally:
                    client.close()
            finally:
                upstream.shutdown()
                child = proxy.process
                if child and child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=8)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
                if child and child.stdout:
                    child.stdout.close()
