"""只在临时目录与回环地址运行打包自检。"""
import asyncio
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import subprocess
import tempfile


def _port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def _broker(directory):
    from app.services.mosquitto_broker import MosquittoBroker
    broker = MosquittoBroker(directory, _port(), "check", secrets.token_hex(20), "127.0.0.1")
    try:
        await broker.start()
    finally:
        await broker.shutdown()


def run():
    import tkinter as tk
    with tempfile.TemporaryDirectory(prefix="csm-check-") as temp:
        directory = Path(temp)
        os.environ.update(HOME=temp, USERPROFILE=temp, CODEX_SESSION_DATA_DIR=temp,
                          CODEX_HOME=str(directory / ".codex"),
                          CODEX_TOKEN_LEDGER_PATH=str(directory / "ledger.sqlite3"))
        os.environ.pop("AUTOLOAD_CONTROL_PORT", None)
        from app.ui.proxy_window import ProxyWindow
        from app.services.proxy_service import ProxyConfig, ProxyService
        from app.services.mosquitto_broker import find_mosquitto
        from app.utils.path_utils import app_root
        from app.version import APP_VERSION
        root = tk.Tk()
        root.withdraw()
        try:
            ProxyWindow.__new__(ProxyWindow)._load_tray_icon().load()
            root.update_idletasks()
        finally:
            root.destroy()
        db = sqlite3.connect(directory / "check.sqlite3")
        try:
            db.execute("CREATE TABLE test (id INTEGER)")
        finally:
            db.close()
        binary = find_mosquitto()
        if not binary or not binary.is_relative_to(app_root()):
            raise RuntimeError("缺少内置 Mosquitto")
        asyncio.run(_broker(directory))
        proxy = ProxyService(ProxyConfig(host="127.0.0.1", port=_port(), use_upstream_proxy=False))
        if Path(proxy._resolve_mitmdump_command()[0]).parent != app_root() or not proxy._proxy_logger_script().is_file():
            raise RuntimeError("代理资源缺失")
        try:
            ok, error = proxy.run()
            if not ok or not proxy.certificate_files()["cer"].is_file():
                raise RuntimeError(error or "临时证书未生成")
            with socket.create_connection(("127.0.0.1", proxy.config.port), timeout=3):
                pass
        finally:
            child = proxy.process
            if child is not None and child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
        print(f"自检通过 {APP_VERSION}", flush=True)
