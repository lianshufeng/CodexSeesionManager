from __future__ import annotations

import json
import os
import hashlib
import tempfile
from functools import wraps
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
import traceback
from threading import Event, Lock, RLock, Thread
from typing import Callable

from app.utils.path_utils import data_root
from app.models import CREDENTIAL_TYPE_CODEX_AUTH, LoadStrategy, LoginCredentials


_MANAGER_METADATA_KEY = "_codex_session_manager"
_LOAD_STRATEGY_NORMAL = LoadStrategy.NORMAL
_LOAD_STRATEGY_PRIORITY = LoadStrategy.PRIORITY
_LOAD_STRATEGY_DISABLED = LoadStrategy.DISABLED
_LOAD_STRATEGIES = {
    _LOAD_STRATEGY_NORMAL,
    _LOAD_STRATEGY_PRIORITY,
    _LOAD_STRATEGY_DISABLED,
}
_FALLBACK_HASH_LENGTH = 32


def _serialize_auth_files(method):
    @wraps(method)
    def serialized(self, *args, **kwargs):
        with self._file_lock:
            return method(self, *args, **kwargs)
    return serialized


@dataclass
class AuthFileRow:
    account_id: str
    refresh_token: str
    last_refresh: str
    user_id: str = ""
    email: str = ""
    plan_type: str = ""
    quota: str = ""
    quota_refresh_time_5h: str = ""
    quota_refresh_time_7d: str = ""
    traffic: int = 0
    current: bool = False
    disabled: bool = False
    load_strategy: str = _LOAD_STRATEGY_NORMAL
    note: str = ""
    file_name: str = ""
    access_token: str = ""


class AuthSyncService:
    def __init__(
        self,
        source_path: Path | None = None,
        target_dir: Path | None = None,
        interval_seconds: float = 1.0,
    ) -> None:
        user_profile = os.environ.get("USERPROFILE") or str(Path.home())
        self.source_path = source_path or Path(user_profile) / ".codex" / "auth.json"
        self.target_dir = target_dir or data_root() / "auth"
        self.interval_seconds = interval_seconds
        self._stop_event = Event()
        self._state_lock = Lock()
        self._file_lock = RLock()
        self._thread: Thread | None = None
        self._on_change: Callable[[], None] | None = None
        self._source_signature: tuple[int, int] | None = None
        self._last_notified_source_signature: tuple[int, int] | None = None
        self._source_state: dict[str, str] | None = None
        self._quota_by_refresh_token: dict[str, str] = {}
        self._plan_type_by_refresh_token: dict[str, str] = {}
        self._user_id_by_refresh_token: dict[str, str] = {}
        self._email_by_refresh_token: dict[str, str] = {}
        self._quota_refresh_time_5h_by_refresh_token: dict[str, str] = {}
        self._quota_refresh_time_7d_by_refresh_token: dict[str, str] = {}
        self._traffic_by_refresh_token: dict[str, int] = {}
        self._access_token_to_refresh_token: dict[str, str] = {}
        self._disabled_refresh_tokens: set[str] = set()

    def set_change_callback(self, callback: Callable[[], None] | None) -> None:
        self._on_change = callback

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._thread = Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()

    def invalidate_cached_state(self) -> None:
        with self._state_lock:
            self._source_signature = None
            self._source_state = None
            self._last_notified_source_signature = None
            self._access_token_to_refresh_token = {}

    def sync_now(self) -> None:
        self._sync_once()

    def update_usage_cache(
        self,
        quota_by_refresh_token: dict[str, str],
        plan_type_by_refresh_token: dict[str, str],
        user_id_by_refresh_token: dict[str, str],
        email_by_refresh_token: dict[str, str],
        quota_refresh_time_5h_by_refresh_token: dict[str, str],
        quota_refresh_time_7d_by_refresh_token: dict[str, str],
    ) -> None:
        with self._state_lock:
            self._quota_by_refresh_token = dict(quota_by_refresh_token)
            self._plan_type_by_refresh_token = dict(plan_type_by_refresh_token)
            self._user_id_by_refresh_token = dict(user_id_by_refresh_token)
            self._email_by_refresh_token = dict(email_by_refresh_token)
            self._quota_refresh_time_5h_by_refresh_token = dict(quota_refresh_time_5h_by_refresh_token)
            self._quota_refresh_time_7d_by_refresh_token = dict(quota_refresh_time_7d_by_refresh_token)

    def increment_traffic_by_access_token(self, access_token: str) -> bool:
        return bool(self.record_traffic_by_access_token(access_token))

    @_serialize_auth_files
    def record_traffic_by_access_token(self, access_token: str) -> str:
        token = access_token.strip()
        if not token:
            return ""

        refresh_token = self.resolve_refresh_token_by_access_token(token)
        if not refresh_token:
            return ""

        with self._state_lock:
            self._traffic_by_refresh_token[refresh_token] = self._traffic_by_refresh_token.get(refresh_token, 0) + 1
        return refresh_token

    def resolve_refresh_token_by_access_token(self, access_token: str) -> str:
        with self._state_lock:
            refresh_token = self._access_token_to_refresh_token.get(access_token)
        if refresh_token:
            return refresh_token

        if not self.target_dir.exists():
            return ""

        for path in sorted(self.target_dir.glob("*.json"), key=lambda item: item.name):
            data = self._read_auth_data(path)
            if data is None:
                continue
            tokens = data.get("tokens")
            if not isinstance(tokens, dict):
                continue
            if str(tokens.get("access_token") or "") != access_token:
                continue
            refresh_token = str(tokens.get("refresh_token") or path.stem)
            with self._state_lock:
                self._access_token_to_refresh_token[access_token] = refresh_token
            return refresh_token
        return ""

    def _run(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._sync_once()
            except Exception as exc:
                print(f"[AuthSync] 后台线程异常: {exc}\n{traceback.format_exc()}", flush=True)
            self._stop_event.wait(self.interval_seconds)

    def _get_file_signature(self, path: Path) -> tuple[int, int] | None:
        try:
            stat_result = path.stat()
        except OSError:
            return None
        return stat_result.st_mtime_ns, stat_result.st_size

    def _read_auth_data(self, path: Path) -> dict[str, object] | None:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        if not isinstance(data, dict):
            return None
        return data

    def _write_auth_data(self, path: Path, data: dict[str, object]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")

    def _safe_auth_file_stem(self, account_id: str, refresh_token: str) -> str:
        stem = "".join(
            char if char.isalnum() or char in ("-", "_", ".") else "_"
            for char in account_id.strip()
        ).strip(" .")
        if stem:
            return stem
        digest = hashlib.sha256(refresh_token.encode("utf-8")).hexdigest()
        return f"rt_{digest[:_FALLBACK_HASH_LENGTH]}"

    def _auth_file_path(self, account_id: str, refresh_token: str) -> Path:
        return self.target_dir / f"{self._safe_auth_file_stem(account_id, refresh_token)}.json"

    @_serialize_auth_files
    def save_logged_in_auth_file(self, data: dict[str, object]) -> tuple[str, str]:
        tokens = data.get("tokens")
        if not isinstance(tokens, dict):
            raise RuntimeError("授权文件格式无效")

        account_id = str(data.get("account_id") or tokens.get("account_id") or "")
        refresh_token = str(tokens.get("refresh_token") or "").strip()
        access_token = str(tokens.get("access_token") or "").strip()
        if not refresh_token or not access_token:
            raise RuntimeError("授权文件缺少必要 token")

        self.target_dir.mkdir(parents=True, exist_ok=True)
        target_path = self._auth_file_path(account_id, refresh_token)
        legacy_path = self._find_auth_file_by_refresh_token(refresh_token)
        metadata_path = target_path if target_path.exists() else legacy_path
        old_refresh_token = ""
        if metadata_path is not None and metadata_path.exists():
            target_data = self._read_auth_data(metadata_path)
            if target_data is not None:
                metadata = self._manager_metadata(target_data)
                if metadata:
                    data[_MANAGER_METADATA_KEY] = dict(metadata)
                target_tokens = target_data.get("tokens")
                if isinstance(target_tokens, dict):
                    old_refresh_token = str(target_tokens.get("refresh_token") or "")

        self._mark_as_codex_auth(data)
        self._write_auth_data(target_path, data)
        if legacy_path is not None and legacy_path != target_path:
            try:
                legacy_path.unlink()
            except OSError:
                pass

        with self._state_lock:
            if old_refresh_token and old_refresh_token != refresh_token:
                self._quota_by_refresh_token.pop(old_refresh_token, None)
                self._plan_type_by_refresh_token.pop(old_refresh_token, None)
                self._user_id_by_refresh_token.pop(old_refresh_token, None)
                self._email_by_refresh_token.pop(old_refresh_token, None)
                self._quota_refresh_time_5h_by_refresh_token.pop(old_refresh_token, None)
                self._quota_refresh_time_7d_by_refresh_token.pop(old_refresh_token, None)
                self._traffic_by_refresh_token[refresh_token] = self._traffic_by_refresh_token.pop(old_refresh_token, 0)
                if old_refresh_token in self._disabled_refresh_tokens:
                    self._disabled_refresh_tokens.discard(old_refresh_token)
                    self._disabled_refresh_tokens.add(refresh_token)
                self._access_token_to_refresh_token = {
                    mapped_access_token: mapped_refresh_token
                    for mapped_access_token, mapped_refresh_token in self._access_token_to_refresh_token.items()
                    if mapped_refresh_token != old_refresh_token
                }
            self._access_token_to_refresh_token[access_token] = refresh_token

        self.invalidate_cached_state()
        if self._on_change is not None:
            try:
                self._on_change()
            except Exception as exc:
                print(f"[AuthSync] 登录授权回调异常: {exc}\n{traceback.format_exc()}", flush=True)
        return account_id, refresh_token

    @_serialize_auth_files
    def save_refreshed_auth_file(
        self,
        original_path: Path,
        data: dict[str, object],
        old_refresh_token: str,
        new_refresh_token: str,
    ) -> None:
        tokens = data.get("tokens")
        if not isinstance(tokens, dict):
            raise RuntimeError("授权文件格式无效")

        account_id = str(data.get("account_id") or tokens.get("account_id") or "")
        target_path = self._auth_file_path(account_id, new_refresh_token)
        current_state = self._read_source_state(force=True)
        was_current = current_state is not None and current_state["refresh_token"] == old_refresh_token

        self._mark_as_codex_auth(data)
        self._write_auth_data(target_path, data)
        if target_path != original_path and original_path.exists():
            original_path.unlink()

        with self._state_lock:
            self._quota_by_refresh_token.pop(old_refresh_token, None)
            self._plan_type_by_refresh_token.pop(old_refresh_token, None)
            self._user_id_by_refresh_token.pop(old_refresh_token, None)
            self._email_by_refresh_token.pop(old_refresh_token, None)
            self._quota_refresh_time_5h_by_refresh_token.pop(old_refresh_token, None)
            self._quota_refresh_time_7d_by_refresh_token.pop(old_refresh_token, None)
            self._traffic_by_refresh_token[new_refresh_token] = self._traffic_by_refresh_token.pop(old_refresh_token, 0)
            if old_refresh_token in self._disabled_refresh_tokens:
                self._disabled_refresh_tokens.discard(old_refresh_token)
                self._disabled_refresh_tokens.add(new_refresh_token)
            self._access_token_to_refresh_token = {
                access_token: mapped_refresh_token
                for access_token, mapped_refresh_token in self._access_token_to_refresh_token.items()
                if mapped_refresh_token != old_refresh_token
            }

        if was_current:
            self.source_path.parent.mkdir(parents=True, exist_ok=True)
            self._write_auth_data(self.source_path, self._strip_manager_metadata(data))

        self.invalidate_cached_state()

    def _find_auth_file_by_refresh_token(self, refresh_token: str) -> Path | None:
        if not self.target_dir.exists():
            return None
        for path in sorted(self.target_dir.glob("*.json"), key=lambda item: item.name):
            data = self._read_auth_data(path)
            if data is None:
                continue
            tokens = data.get("tokens")
            if not isinstance(tokens, dict):
                continue
            if str(tokens.get("refresh_token") or path.stem) == refresh_token:
                return path
        return None

    def _manager_metadata(self, data: dict[str, object]) -> dict[str, object]:
        metadata = data.get(_MANAGER_METADATA_KEY)
        return metadata if isinstance(metadata, dict) else {}

    @_serialize_auth_files
    def get_login_credentials(self, refresh_token: str) -> dict[str, str]:
        target_path = self._find_auth_file_by_refresh_token(refresh_token)
        if target_path is None:
            return {}
        data = self._read_auth_data(target_path)
        if data is None:
            return {}
        metadata = self._manager_metadata(data)
        credentials = metadata.get("login_credentials")
        if not isinstance(credentials, dict):
            return {}
        return {
            "email": str(credentials.get("email") or "").strip(),
            "password": str(credentials.get("password") or ""),
            "totp_secret": str(credentials.get("totp_secret") or "").strip(),
        }

    @_serialize_auth_files
    def set_login_credentials(
        self,
        refresh_token: str,
        email: str,
        password: str,
        totp_secret: str,
    ) -> tuple[bool, str]:
        target_path = self._find_auth_file_by_refresh_token(refresh_token)
        if target_path is None:
            return False, f"找不到刷新令牌对应的授权文件: {refresh_token}"
        data = self._read_auth_data(target_path)
        if data is None:
            return False, f"授权文件格式无效: {target_path}"
        metadata = dict(self._manager_metadata(data))
        credentials = LoginCredentials.from_dict({
            "email": email.strip(),
            "password": password,
            "totp_secret": totp_secret.strip(),
        })
        try:
            credentials.validate()
        except ValueError as exc:
            return False, str(exc)
        values = {"email": credentials.email, "password": credentials.password, "totp_secret": credentials.totp_secret}
        if any(values.values()):
            metadata["login_credentials"] = values
            data[_MANAGER_METADATA_KEY] = metadata
        else:
            metadata.pop("login_credentials", None)
            if metadata:
                data[_MANAGER_METADATA_KEY] = metadata
            else:
                data.pop(_MANAGER_METADATA_KEY, None)
        try:
            self._write_auth_data(target_path, data)
        except OSError as exc:
            return False, str(exc)
        return True, ""

    def _load_strategy(self, data: dict[str, object]) -> str:
        metadata = self._manager_metadata(data)
        strategy = str(metadata.get("load_strategy") or "").strip()
        if strategy in _LOAD_STRATEGIES:
            return strategy
        if bool(metadata.get("disabled")):
            return _LOAD_STRATEGY_DISABLED
        return _LOAD_STRATEGY_NORMAL

    def _auth_note(self, data: dict[str, object]) -> str:
        return " ".join(str(self._manager_metadata(data).get("note") or "").split())

    def _credential_type(self, data: dict[str, object]) -> str:
        value = str(self._manager_metadata(data).get("credential_type") or "").strip()
        return value or CREDENTIAL_TYPE_CODEX_AUTH

    def _mark_as_codex_auth(self, data: dict[str, object]) -> None:
        metadata = dict(self._manager_metadata(data))
        metadata["credential_type"] = CREDENTIAL_TYPE_CODEX_AUTH
        data[_MANAGER_METADATA_KEY] = metadata

    def _strip_manager_metadata(self, data: dict[str, object]) -> dict[str, object]:
        cleaned = dict(data)
        cleaned.pop(_MANAGER_METADATA_KEY, None)
        return cleaned

    def _parse_last_refresh_timestamp(self, text: str) -> float:
        value = text.strip()
        if not value:
            return 0.0
        if value.endswith("Z"):
            value = f"{value[:-1]}+00:00"
        try:
            return datetime.fromisoformat(value).timestamp()
        except ValueError:
            return 0.0

    def _is_target_newer_than_source(self, target_last_refresh: str, source_last_refresh: str) -> bool:
        return self._parse_last_refresh_timestamp(target_last_refresh) > self._parse_last_refresh_timestamp(source_last_refresh)

    def _read_source_state(self, force: bool = False) -> dict[str, str] | None:
        signature = self._get_file_signature(self.source_path)
        if signature is None:
            return None

        with self._state_lock:
            if not force and signature == self._source_signature and self._source_state is not None:
                return self._source_state

        data = self._read_auth_data(self.source_path)
        if data is None:
            return None

        tokens = data.get("tokens")
        if not isinstance(tokens, dict):
            return None

        refresh_token = str(tokens.get("refresh_token") or "")
        access_token = str(tokens.get("access_token") or "")
        if not refresh_token or not access_token:
            return None

        state = {
            "account_id": str(data.get("account_id") or tokens.get("account_id") or ""),
            "refresh_token": refresh_token,
            "access_token": access_token,
            "last_refresh": str(data.get("last_refresh") or ""),
        }
        with self._state_lock:
            self._source_signature = signature
            self._source_state = state
        return state

    @_serialize_auth_files
    def get_current_access_auth(self) -> tuple[str, str]:
        state = self._read_source_state()
        return (state["access_token"], state["account_id"]) if state else ("", "")

    @_serialize_auth_files
    def _sync_once(self) -> None:
        file_signature = self._get_file_signature(self.source_path)
        if file_signature is None:
            return

        source_state = self._read_source_state()
        if source_state is None:
            return

        refresh_token = source_state["refresh_token"]
        content_signature = (
            source_state["account_id"],
            source_state["refresh_token"],
            source_state["access_token"],
            source_state["last_refresh"],
        )

        self.target_dir.mkdir(parents=True, exist_ok=True)
        target_path = self._auth_file_path(source_state["account_id"], refresh_token)
        legacy_path = self._find_auth_file_by_refresh_token(refresh_token)
        metadata_path = target_path if target_path.exists() else legacy_path
        target_state = None
        target_metadata: dict[str, object] = {}
        if metadata_path is not None and metadata_path.exists():
            target_data = self._read_auth_data(metadata_path)
            if target_data is not None:
                target_metadata = dict(self._manager_metadata(target_data))
                target_tokens = target_data.get("tokens")
                if isinstance(target_tokens, dict):
                    target_state = (
                        str(target_data.get("account_id") or target_tokens.get("account_id") or ""),
                        str(target_tokens.get("refresh_token") or ""),
                        str(target_tokens.get("access_token") or ""),
                        str(target_data.get("last_refresh") or ""),
                    )

        copied = False
        target_is_newer = (
            target_state is not None
            and target_state[1] == source_state["refresh_token"]
            and self._is_target_newer_than_source(target_state[3], source_state["last_refresh"])
        )
        if target_state != content_signature and not target_is_newer:
            source_data = self._read_auth_data(self.source_path)
            if source_data is not None:
                if target_metadata:
                    source_data[_MANAGER_METADATA_KEY] = target_metadata
                else:
                    source_data.pop(_MANAGER_METADATA_KEY, None)
                self._mark_as_codex_auth(source_data)
                self._write_auth_data(target_path, source_data)
                if legacy_path is not None and legacy_path != target_path:
                    try:
                        legacy_path.unlink()
                    except OSError:
                        pass
                copied = True

        source_changed = file_signature != self._last_notified_source_signature
        if source_changed:
            self._last_notified_source_signature = file_signature
        if (source_changed or copied) and self._on_change is not None:
            try:
                self._on_change()
            except Exception as exc:
                print(f"[AuthSync] 同步回调异常: {exc}\n{traceback.format_exc()}", flush=True)

    @_serialize_auth_files
    def apply_cloud_version(self, version_root: Path, apply_version: Callable[[Path], None]) -> str:
        """在同一文件锁内应用云端数据，并协调当前账号的授权。"""
        staged_auth = version_root / "auth"
        current = self._read_auth_data(self.source_path)
        state = self._read_source_state(force=True)
        replacement = None
        message = ""
        if staged_auth.is_dir() and current is not None and state is not None:
            matches = []
            for path in staged_auth.glob("*.json"):
                data = self._read_auth_data(path)
                tokens = data.get("tokens") if data is not None else None
                if not isinstance(tokens, dict):
                    continue
                account_id = str(data.get("account_id") or tokens.get("account_id") or "")
                if (state["account_id"] and account_id == state["account_id"]) or (
                    not state["account_id"] and tokens.get("refresh_token") == state["refresh_token"]
                ):
                    matches.append((path, data))
            if len(matches) > 1:
                raise RuntimeError("云端存在多个当前账号授权，无法确定版本，未应用拉取数据。")
            if matches:
                path, data = matches[0]
                tokens = data["tokens"]
                same_tokens = all(tokens.get(key) == state[key] for key in ("refresh_token", "access_token"))
                cloud_time = self._parse_last_refresh_timestamp(str(data.get("last_refresh") or ""))
                local_time = self._parse_last_refresh_timestamp(state["last_refresh"])
                if not same_tokens and tokens.get("refresh_token") and tokens.get("access_token") and cloud_time > local_time > 0:
                    replacement = self._strip_manager_metadata(data)
                    message = "当前账号已更新为云端较新的授权。"
                elif not same_tokens or local_time > cloud_time:
                    retained = dict(current)
                    retained[_MANAGER_METADATA_KEY] = dict(self._manager_metadata(data))
                    self._mark_as_codex_auth(retained)
                    self._write_auth_data(path, retained)
                    message = "已保留当前授权：云端版本较旧，或令牌、刷新时间存在冲突。"
            else:
                retained = dict(current)
                self._mark_as_codex_auth(retained)
                retained_path = staged_auth / self._auth_file_path(state["account_id"], state["refresh_token"]).name
                if retained_path.exists():
                    raise RuntimeError("云端文件名与当前账号冲突，未应用拉取数据。")
                self._write_auth_data(retained_path, retained)
                message = "云端没有当前账号，已保留当前授权及管理记录。"

        # 下载期间的新登录已由上面的实时读取处理；应用前再次检查外部修改。
        if staged_auth.is_dir():
            for path in staged_auth.glob("*.json"):
                data = self._read_auth_data(path)
                tokens = data.get("tokens") if data is not None else None
                if not isinstance(tokens, dict):
                    continue
                account_id = str(data.get("account_id") or tokens.get("account_id") or "")
                refresh_token = str(tokens.get("refresh_token") or "")
                local_path = self._auth_file_path(account_id, refresh_token)
                if not local_path.exists():
                    local_path = self._find_auth_file_by_refresh_token(refresh_token)
                local_data = self._read_auth_data(local_path) if local_path is not None else None
                local_credentials = self._manager_metadata(local_data or {}).get("login_credentials")
                metadata = dict(self._manager_metadata(data))
                if "login_credentials" not in metadata and isinstance(local_credentials, dict):
                    metadata["login_credentials"] = dict(local_credentials)
                data[_MANAGER_METADATA_KEY] = metadata
                self._write_auth_data(path, data)
        if self._read_auth_data(self.source_path) != current:
            raise RuntimeError("当前授权在拉取期间发生变化，请重新拉取。")
        try:
            apply_version(version_root)
            if self._read_auth_data(self.source_path) != current:
                self._sync_once()
                message = "当前授权在应用期间发生变化，已保留最新本地授权。"
            elif replacement is not None:
                self.source_path.parent.mkdir(parents=True, exist_ok=True)
                temporary_path = None
                try:
                    with tempfile.NamedTemporaryFile(dir=self.source_path.parent, suffix=".tmp", delete=False) as temporary:
                        temporary_path = Path(temporary.name)
                    self._write_auth_data(temporary_path, replacement)
                    temporary_path.replace(self.source_path)
                    new_token = str(replacement["tokens"]["refresh_token"])
                    old_token = state["refresh_token"]
                    if new_token != old_token:
                        with self._state_lock:
                            self._traffic_by_refresh_token[new_token] = (
                                self._traffic_by_refresh_token.get(new_token, 0)
                                + self._traffic_by_refresh_token.pop(old_token, 0)
                            )
                finally:
                    if temporary_path is not None:
                        temporary_path.unlink(missing_ok=True)
        finally:
            self.invalidate_cached_state()
            if self._on_change is not None:
                try:
                    self._on_change()
                except Exception as exc:
                    print(f"[AuthSync] 云同步回调异常: {exc}\n{traceback.format_exc()}", flush=True)
        return message

    @_serialize_auth_files
    def activate_auth_file(self, refresh_token: str) -> tuple[bool, str]:
        if not refresh_token:
            return False, "刷新令牌不能为空。"

        self.target_dir.mkdir(parents=True, exist_ok=True)
        target_path = self._find_auth_file_by_refresh_token(refresh_token)
        if target_path is None:
            return False, f"找不到刷新令牌对应的授权文件: {refresh_token}"

        try:
            data = self._read_auth_data(target_path)
            if data is None:
                return False, f"授权文件格式无效: {target_path}"
            self.source_path.parent.mkdir(parents=True, exist_ok=True)
            self._write_auth_data(self.source_path, self._strip_manager_metadata(data))
        except OSError as exc:
            return False, str(exc)

        with self._state_lock:
            self._source_signature = None
            self._source_state = None
            self._last_notified_source_signature = None

        if self._on_change is not None:
            try:
                self._on_change()
            except Exception as exc:
                print(f"[AuthSync] 激活回调异常: {exc}\n{traceback.format_exc()}", flush=True)
        return True, ""

    @_serialize_auth_files
    def delete_auth_file(self, refresh_token: str) -> tuple[bool, str]:
        if not refresh_token:
            return False, "刷新令牌不能为空。"

        self.target_dir.mkdir(parents=True, exist_ok=True)
        target_path = self._find_auth_file_by_refresh_token(refresh_token)
        if target_path is None:
            return False, f"找不到刷新令牌对应的授权文件: {refresh_token}"

        current_state = self._read_source_state(force=True)
        current_refresh_token = current_state["refresh_token"] if current_state is not None else ""

        try:
            if current_refresh_token == refresh_token and self.source_path.exists():
                self.source_path.unlink()
            target_path.unlink()
        except OSError as exc:
            return False, str(exc)

        with self._state_lock:
            self._quota_by_refresh_token.pop(refresh_token, None)
            self._plan_type_by_refresh_token.pop(refresh_token, None)
            self._user_id_by_refresh_token.pop(refresh_token, None)
            self._email_by_refresh_token.pop(refresh_token, None)
            self._quota_refresh_time_5h_by_refresh_token.pop(refresh_token, None)
            self._quota_refresh_time_7d_by_refresh_token.pop(refresh_token, None)
            self._traffic_by_refresh_token.pop(refresh_token, None)
            self._disabled_refresh_tokens.discard(refresh_token)
            self._access_token_to_refresh_token = {
                access_token: mapped_refresh_token
                for access_token, mapped_refresh_token in self._access_token_to_refresh_token.items()
                if mapped_refresh_token != refresh_token
            }
            if current_refresh_token == refresh_token:
                self._source_signature = None
                self._source_state = None
                self._last_notified_source_signature = None

        if self._on_change is not None:
            try:
                self._on_change()
            except Exception as exc:
                print(f"[AuthSync] 删除回调异常: {exc}\n{traceback.format_exc()}", flush=True)
        return True, ""

    @_serialize_auth_files
    def set_auth_load_strategy(self, refresh_token: str, load_strategy: str) -> tuple[bool, str]:
        if not refresh_token:
            return False, "刷新令牌不能为空。"

        strategy = load_strategy.strip()
        if strategy not in _LOAD_STRATEGIES:
            return False, f"负载策略无效: {load_strategy}"

        self.target_dir.mkdir(parents=True, exist_ok=True)
        target_path = self._find_auth_file_by_refresh_token(refresh_token)
        if target_path is None:
            return False, f"找不到刷新令牌对应的授权文件: {refresh_token}"

        data = self._read_auth_data(target_path)
        if data is None:
            return False, f"授权文件格式无效: {target_path}"

        metadata = dict(self._manager_metadata(data))
        metadata.pop("disabled", None)
        if strategy != _LOAD_STRATEGY_NORMAL:
            metadata["load_strategy"] = strategy
            data[_MANAGER_METADATA_KEY] = metadata
        else:
            metadata.pop("load_strategy", None)
            if metadata:
                data[_MANAGER_METADATA_KEY] = metadata
            else:
                data.pop(_MANAGER_METADATA_KEY, None)

        try:
            self._write_auth_data(target_path, data)
        except OSError as exc:
            return False, str(exc)

        with self._state_lock:
            if strategy == _LOAD_STRATEGY_DISABLED:
                self._disabled_refresh_tokens.add(refresh_token)
            else:
                self._disabled_refresh_tokens.discard(refresh_token)

        if self._on_change is not None:
            try:
                self._on_change()
            except Exception as exc:
                print(f"[AuthSync] 负载策略回调异常: {exc}\n{traceback.format_exc()}", flush=True)
        return True, ""

    def set_auth_disabled(self, refresh_token: str, disabled: bool) -> tuple[bool, str]:
        strategy = _LOAD_STRATEGY_DISABLED if disabled else _LOAD_STRATEGY_NORMAL
        return self.set_auth_load_strategy(refresh_token, strategy)

    @_serialize_auth_files
    def set_auth_note(self, refresh_token: str, note: str) -> tuple[bool, str]:
        if not refresh_token:
            return False, "刷新令牌不能为空。"

        self.target_dir.mkdir(parents=True, exist_ok=True)
        target_path = self._find_auth_file_by_refresh_token(refresh_token)
        if target_path is None:
            return False, f"找不到刷新令牌对应的授权文件: {refresh_token}"

        data = self._read_auth_data(target_path)
        if data is None:
            return False, f"授权文件格式无效: {target_path}"

        metadata = dict(self._manager_metadata(data))
        value = " ".join(note.split())
        if value:
            metadata["note"] = value
            data[_MANAGER_METADATA_KEY] = metadata
        else:
            metadata.pop("note", None)
            if metadata:
                data[_MANAGER_METADATA_KEY] = metadata
            else:
                data.pop(_MANAGER_METADATA_KEY, None)

        try:
            self._write_auth_data(target_path, data)
        except OSError as exc:
            return False, str(exc)

        if self._on_change is not None:
            try:
                self._on_change()
            except Exception as exc:
                print(f"[AuthSync] 备注回调异常: {exc}\n{traceback.format_exc()}", flush=True)
        return True, ""

    @_serialize_auth_files
    def list_auth_rows(self) -> list[AuthFileRow]:
        current_state = self._read_source_state()
        current_refresh_token = current_state["refresh_token"] if current_state is not None else ""

        rows: list[AuthFileRow] = []
        with self._state_lock:
            quota_by_refresh_token = dict(self._quota_by_refresh_token)
            plan_type_by_refresh_token = dict(self._plan_type_by_refresh_token)
            user_id_by_refresh_token = dict(self._user_id_by_refresh_token)
            email_by_refresh_token = dict(self._email_by_refresh_token)
            quota_refresh_time_5h_by_refresh_token = dict(self._quota_refresh_time_5h_by_refresh_token)
            quota_refresh_time_7d_by_refresh_token = dict(self._quota_refresh_time_7d_by_refresh_token)
            traffic_by_refresh_token = dict(self._traffic_by_refresh_token)
            disabled_refresh_tokens = set(self._disabled_refresh_tokens)
        if not self.target_dir.exists():
            return rows

        for path in sorted(self.target_dir.glob("*.json"), key=lambda item: item.name):
            data = self._read_auth_data(path)
            if data is None:
                continue
            if self._credential_type(data) != CREDENTIAL_TYPE_CODEX_AUTH:
                continue

            tokens = data.get("tokens")
            if not isinstance(tokens, dict):
                continue

            refresh_token = str(tokens.get("refresh_token") or path.stem)
            access_token = str(tokens.get("access_token") or "")
            load_strategy = self._load_strategy(data)
            disabled = load_strategy == _LOAD_STRATEGY_DISABLED or refresh_token in disabled_refresh_tokens
            if disabled:
                load_strategy = _LOAD_STRATEGY_DISABLED
            with self._state_lock:
                self._access_token_to_refresh_token[access_token] = refresh_token
            rows.append(
                AuthFileRow(
                    account_id=str(data.get("account_id") or tokens.get("account_id") or ""),
                    refresh_token=refresh_token,
                    last_refresh=str(data.get("last_refresh") or ""),
                    user_id=user_id_by_refresh_token.get(refresh_token, ""),
                    email=email_by_refresh_token.get(refresh_token, ""),
                    quota=quota_by_refresh_token.get(refresh_token, ""),
                    plan_type=plan_type_by_refresh_token.get(refresh_token, ""),
                    quota_refresh_time_5h=quota_refresh_time_5h_by_refresh_token.get(refresh_token, ""),
                    quota_refresh_time_7d=quota_refresh_time_7d_by_refresh_token.get(refresh_token, ""),
                    traffic=traffic_by_refresh_token.get(refresh_token, 0),
                    current=refresh_token == current_refresh_token,
                    disabled=disabled,
                    load_strategy=load_strategy,
                    note=self._auth_note(data),
                    file_name=path.name,
                    access_token=access_token,
                )
            )

        return rows
