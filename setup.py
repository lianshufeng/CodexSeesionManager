import sys
import os
from pathlib import Path

from cx_Freeze import setup, Executable
from app.version import APP_VERSION

project_root = Path(__file__).resolve().parent
site_packages_dir = (Path(sys.prefix) / "Lib" / "site-packages" if sys.platform == "win32" else
                     Path(sys.prefix) / "lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages")
from app.services.response_token_speed_service import prepare_tokenizer_cache
from app.services.mosquitto_broker import find_mosquitto

mosquitto_exe = find_mosquitto()
if mosquitto_exe is None:
    raise RuntimeError("构建远程状态服务需要 Mosquitto，请先安装或准备可执行文件")

tokenizer_cache = project_root / "app/services/tokenizer_cache"
prepare_tokenizer_cache(tokenizer_cache)
include_files = [
    ("app/models.py", "models.py"),
    ("app/services/app_server_probe.js", "lib/app/services/app_server_probe.js"),
    ("app/services/app_server_parent_probe.js", "lib/app/services/app_server_parent_probe.js"),
    (str(tokenizer_cache), "lib/app/services/tokenizer_cache"),
    ("app/services/response_token_speed_service.py", "response_token_speed_service.py"),
    ("app/services/response_content_counter.py", "response_content_counter.py"),
    ("app/services/response_payload_reader.py", "response_payload_reader.py"),
    ("app/services/response_usage_ledger.py", "response_usage_ledger.py"),
    ("app/services/proxy_logger_addon.py", "proxy_logger_addon.py"),
    ("app/services/timezone_proxy_addon.py", "timezone_proxy_addon.py"),
    ("app/services/timezone_rewrite_service.py", "timezone_rewrite_service.py"),
    ("app/services/language_rewrite_service.py", "language_rewrite_service.py"),
]
if sys.platform == "win32":
    include_files.extend([("icon/icon.ico", "icon/icon.ico"), ("icon/tray_icon.ico", "icon/tray_icon.ico")])
else:
    include_files.append(("icon/tray_icon.png", "icon/tray_icon.png"))
if mosquitto_exe is not None:
    mosquitto_name = "mosquitto.exe" if sys.platform == "win32" else "mosquitto"
    include_files.append((str(mosquitto_exe), f"mosquitto/{mosquitto_name}"))
    for dll in mosquitto_exe.parent.glob("*.dll"):
        include_files.append((str(dll), f"mosquitto/{dll.name}"))
    for name in ("NOTICE.md", "edl-v10", "epl-v20", "LICENSE.txt", "OPENSSL-LICENSE.txt"):
        license_file = mosquitto_exe.parent / name
        if license_file.is_file():
            include_files.append((str(license_file), f"mosquitto/{name}"))

mitmproxy_windows_dir = site_packages_dir / "mitmproxy_windows"
if sys.platform == "win32" and mitmproxy_windows_dir.exists():
    for filename in ("windows-redirector.exe", "WinDivert.dll", "WinDivert.lib", "WinDivert64.sys"):
        file_path = mitmproxy_windows_dir / filename
        if file_path.exists():
            include_files.append((str(file_path), f"lib/mitmproxy_windows/{filename}"))

setup(
    name="codex_session",
    version=APP_VERSION,
    description="Codex Session Manager",
    executables=[
        Executable("main.py", target_name="codex_session.exe" if sys.platform == "win32" else "CodexSeesionManager", base="gui", icon="icon/icon.ico" if sys.platform == "win32" else None),
        Executable("mitmdump_entry.py", target_name="mitmdump.exe" if sys.platform == "win32" else "mitmdump", base="console"),
    ],
    options={
        **({"bdist_mac": {"bundle_name": "CodexSeesionManager", "iconfile": "build/icon.icns",
                          "plist_items": [("CFBundleIdentifier", "io.github.lianshufeng.CodexSeesionManager"),
                                          ("CFBundleShortVersionString", APP_VERSION)]}}
           if sys.platform == "darwin" else {}),
        "build_exe": {
            "build_exe": os.environ.get("BUILD_EXE_DIR", str(project_root / "build" / ("exe.win-amd64-3.13" if sys.platform == "win32" else "exe.macosx"))),
            "include_files": include_files,
            "include_msvcr": sys.platform == "win32",
            "includes": ["frida._frida", "win32crypt"] if sys.platform == "win32" else ["websockets.asyncio.client", "keyring.backends.macOS"],
            "packages": ["mitmproxy", "mitmproxy_rs"] + (["mitmproxy_windows", "frida"] if sys.platform == "win32" else ["mitmproxy_macos", "websockets"]) + ["psutil", "websocket", "pystray", "PIL", "app", "tiktoken", "tiktoken_ext", "tzdata", "playwright", "pyotp", "amqtt"],
            "excludes": []  # 不需要的库可以排除掉
        }
    }
)
