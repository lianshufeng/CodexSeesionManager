from __future__ import annotations

import base64
import subprocess
import sys


_SERVICE = "CodexSeesionManager"


def protect_secret(value: str) -> str:
    if sys.platform == "win32":
        import win32crypt
        return "dpapi:" + win32crypt.CryptProtectData(value.encode("utf-8"), None, None, None, None, 1).hex()
    if sys.platform == "darwin":
        result = subprocess.run(
            ["security", "add-generic-password", "-a", _SERVICE, "-s", _SERVICE, "-w", value, "-U"],
            capture_output=True,
        )
        if result.returncode == 0:
            return "keychain:" + base64.urlsafe_b64encode(value.encode()).decode()
    return "plain:" + base64.urlsafe_b64encode(value.encode()).decode()


def unprotect_secret(value: str) -> str:
    if value.startswith("dpapi:"):
        import win32crypt
        return win32crypt.CryptUnprotectData(bytes.fromhex(value[6:]), None, None, None, 1)[1].decode("utf-8")
    if value.startswith("keychain:") and sys.platform == "darwin":
        result = subprocess.run(
            ["security", "find-generic-password", "-a", _SERVICE, "-s", _SERVICE, "-w"],
            capture_output=True,
        )
        if result.returncode == 0:
            return result.stdout.decode("utf-8").rstrip("\r\n")
    if value.startswith(("keychain:", "plain:")):
        return base64.urlsafe_b64decode(value.split(":", 1)[1]).decode("utf-8")
    # Compatibility with the pre-platform format used by Windows builds.
    if sys.platform == "win32":
        import win32crypt
        return win32crypt.CryptUnprotectData(bytes.fromhex(value), None, None, None, 1)[1].decode("utf-8")
    raise ValueError("无法解码凭据")
