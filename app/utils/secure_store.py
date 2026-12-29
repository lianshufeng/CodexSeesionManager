from __future__ import annotations

import sys


_SERVICE = "CodexSeesionManager"


def protect_secret(value: str) -> str:
    if sys.platform == "win32":
        import win32crypt
        return win32crypt.CryptProtectData(value.encode("utf-8"), None, None, None, None, 1).hex()
    if sys.platform == "darwin":
        from keyring.backends.macOS import Keyring
        Keyring().set_password(_SERVICE, "mqtt", value)
        return "keychain:mqtt"
    raise RuntimeError("当前平台没有可用的凭据存储")


def unprotect_secret(value: str) -> str:
    if value == "keychain:mqtt" and sys.platform == "darwin":
        from keyring.backends.macOS import Keyring
        password = Keyring().get_password(_SERVICE, "mqtt")
        if password is None:
            raise ValueError("钥匙串中没有 MQTT 凭据")
        return password
    # Compatibility with the pre-platform format used by Windows builds.
    if sys.platform == "win32":
        import win32crypt
        return win32crypt.CryptUnprotectData(bytes.fromhex(value.removeprefix("dpapi:")), None, None, None, 1)[1].decode("utf-8")
    raise ValueError("无法解码凭据")
