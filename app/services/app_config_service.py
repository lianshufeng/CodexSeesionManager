from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from app.utils.path_utils import data_root
from app.models import CredentialType


@dataclass
class AppConfig:
    port: int = 8080
    upstream_proxy: str = "127.0.0.1:1088"
    use_upstream_proxy: bool = True
    auto_load: bool = True
    auto_retry: bool = False
    quota_warmup: bool = False
    quota_warmup_model: str = "gpt-6-luna"
    auto_reset_credit: bool = False
    active_credential_type: str = CredentialType.CODEX_AUTH
    active_credential_id: str = ""
    relay_previous_model_provider_line: str = ""
    cloud_s3_address: str = ""
    cloud_bucket_name: str = ""
    cloud_account: str = ""
    cloud_password: str = ""
    timezone_override: bool = True
    timezone_name: str = "Asia/Tokyo"
    language_override: bool = True
    language_name: str = "ja-JP"
    auto_start_codex: bool = False
    first_text_timeout: bool = False
    round_robin: bool = False


class AppConfigService:
    def __init__(self, config_path: Path | None = None) -> None:
        self.config_path = config_path or data_root() / "config.json"

    def exists(self) -> bool:
        return self.config_path.exists()

    def load(self) -> AppConfig | None:
        if not self.config_path.exists():
            return None
        try:
            data = json.loads(self.config_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        if not isinstance(data, dict):
            return None
        try:
            port = int(data.get("port") or 8080)
        except (TypeError, ValueError):
            port = 8080
        upstream_proxy = str(data.get("upstream_proxy") or "127.0.0.1:1088")
        use_upstream_proxy = bool(data.get("use_upstream_proxy", True))
        auto_load = bool(data.get("auto_load", True))
        quota_warmup = bool(data.get("quota_warmup", False))
        try:
            active_credential_type = CredentialType(data.get("active_credential_type") or CredentialType.CODEX_AUTH)
        except (TypeError, ValueError):
            active_credential_type = CredentialType.CODEX_AUTH
        cloud_storage = data.get("cloud_storage")
        if not isinstance(cloud_storage, dict):
            cloud_storage = {}
        return AppConfig(
            timezone_override=bool(data.get("timezone_override", True)),
            timezone_name=str(data.get("timezone_name") or "Asia/Tokyo"),
            language_override=bool(data.get("language_override", True)),
            language_name=str(data.get("language_name") or "ja-JP"),
            port=port,
            upstream_proxy=upstream_proxy,
            use_upstream_proxy=use_upstream_proxy,
            auto_load=auto_load,
            auto_retry=bool(data.get("auto_retry", False)),
            auto_start_codex=data.get("auto_start_codex") is True,
            first_text_timeout=data.get("first_text_timeout") is True,
            round_robin=data.get("round_robin") is True,
            quota_warmup=quota_warmup,
            quota_warmup_model=str(data.get("quota_warmup_model") or "gpt-6-luna").strip() or "gpt-6-luna",
            auto_reset_credit=bool(data.get("auto_reset_credit", False)),
            active_credential_type=active_credential_type,
            active_credential_id=str(data.get("active_credential_id") or ""),
            relay_previous_model_provider_line=str(data.get("relay_previous_model_provider_line") or ""),
            cloud_s3_address=str(cloud_storage.get("s3_address") or ""),
            cloud_bucket_name=str(cloud_storage.get("bucket_name") or ""),
            cloud_account=str(cloud_storage.get("account") or ""),
            cloud_password=str(cloud_storage.get("password") or ""),
        )

    def save(self, config: AppConfig) -> None:
        self.config_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "timezone_override": config.timezone_override,
            "timezone_name": config.timezone_name,
            "language_override": config.language_override,
            "language_name": config.language_name,
            "port": config.port,
            "upstream_proxy": config.upstream_proxy,
            "use_upstream_proxy": config.use_upstream_proxy,
            "auto_load": config.auto_load,
            "auto_retry": config.auto_retry,
            "auto_start_codex": config.auto_start_codex,
            "first_text_timeout": config.first_text_timeout,
            "round_robin": config.round_robin,
            "quota_warmup": config.quota_warmup,
            "quota_warmup_model": config.quota_warmup_model,
            "auto_reset_credit": config.auto_reset_credit,
            "active_credential_type": config.active_credential_type,
            "active_credential_id": config.active_credential_id,
            "relay_previous_model_provider_line": config.relay_previous_model_provider_line,
            "cloud_storage": {
                "s3_address": config.cloud_s3_address,
                "bucket_name": config.cloud_bucket_name,
                "account": config.cloud_account,
                "password": config.cloud_password,
            },
        }
        self.config_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
