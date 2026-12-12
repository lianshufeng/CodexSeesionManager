from dataclasses import dataclass, field
from enum import StrEnum
from typing import List


class CredentialType(StrEnum):
    CODEX_AUTH = "codex_auth"
    RELAY_API = "relay_api"


class LoadStrategy(StrEnum):
    NORMAL = "normal"
    PRIORITY = "priority"
    DISABLED = "disabled"


class CloudSyncAction(StrEnum):
    REFRESH = "refresh"
    UPLOAD = "upload"
    PULL = "pull"
    DELETE = "delete"


class ProxyKillReason(StrEnum):
    NONE = ""
    QUOTA_DROP = "quota_drop"
    TOKEN_MISMATCH = "token_mismatch"


class ProxyControlMessage(StrEnum):
    AUTH = "AUTH"
    USED = "USED"
    MODEL_AUTH_USED = "MODEL_AUTH_USED"
    RATE_LIMIT = "RATE_LIMIT"
    RATE_LIMIT_MISS = "RATE_LIMIT_MISS"
    AUTOLOAD_NO_CANDIDATES = "AUTOLOAD_NO_CANDIDATES"
    FIRST_TEXT_DELAY = "FIRST_TEXT_DELAY"
    FIRST_TEXT_STATUS = "FIRST_TEXT_STATUS"
    FIRST_TEXT_TIMEOUT = "FIRST_TEXT_TIMEOUT"
    FIRST_TEXT_RECOVER = "FIRST_TEXT_RECOVER"
    MODEL_OUTPUT = "MODEL_OUTPUT"
    RESPONSE_PROGRESS_BACKUP = "RESPONSE_PROGRESS_BACKUP"
    DISCOVERY = "DISCOVERY"
    TURN_RETRY = "TURN_RETRY"
    RESELECT = "RESELECT"
    PINGPONG = "PINGPONG"
    MANUAL_KILL = "MANUAL_KILL"
    IDLE_TIMEOUT = "IDLE_TIMEOUT"
    KILL_RESULT = "KILL_RESULT"
    MANUAL_KILL_RESULT = "MANUAL_KILL_RESULT"
    TRAFFIC = "TRAFFIC"
    TOKEN_SPEED = "TOKEN_SPEED"


PROXY_ACK_OK = "OK"
PROXY_ACK_YES = "1"
PROXY_ACK_NO = "0"
QUOTA_WARMUP_ORIGINATOR = "codex_session_manager"
FIRST_TEXT_TIMEOUT_SECONDS = 9
RESPONSE_PROGRESS_TIMEOUT_SECONDS = 35
RESPONSE_PROGRESS_TIMEOUT_MIN_SECONDS = 15
RESPONSE_PROGRESS_TIMEOUT_MAX_SECONDS = 60


class ResetCreditResult(StrEnum):
    RESET = "reset"
    NOTHING_TO_RESET = "nothing_to_reset"
    NO_CREDIT = "no_credit"
    ALREADY_REDEEMED = "already_redeemed"


CREDENTIAL_TYPE_CODEX_AUTH = CredentialType.CODEX_AUTH
CREDENTIAL_TYPE_RELAY_API = CredentialType.RELAY_API


@dataclass(frozen=True, slots=True)
class QuotaWindow:
    remaining_percent: float
    reset_at: float
    duration_seconds: float


@dataclass
class RelayConfig:
    credential_id: str
    name: str
    base_url: str
    api_key: str
    model: str = ""
    note: str = ""
    file_name: str = ""


@dataclass
class UserProfile:
    user_id: str = "-"
    user_name: str = "-"
    user_email: str = "-"
    expire_time: str = "-"


@dataclass
class AccountToken:
    account_id: str
    plan_type: str
    structure: str
    access_token: str
    session_token: str


@dataclass
class SessionViewData:
    profile: UserProfile
    accounts: List[AccountToken]


@dataclass
class SessionFetchResult:
    view_data: SessionViewData
    message: str = ""


@dataclass(frozen=True, slots=True)
class ResetCredit:
    credit_id: str
    granted_at: float
    expires_at: float | None = None


@dataclass(slots=True)
class AutoResetCreditAttempt:
    credit: ResetCredit
    retry_at: float


@dataclass(frozen=True, slots=True)
class ResetCreditInfo:
    available_count: int
    expiry_times: tuple[str, ...] = ()
    expiry_timestamps: tuple[float, ...] = ()
    credits: tuple[ResetCredit, ...] = ()


@dataclass(frozen=True, slots=True)
class ResetCreditState:
    info: ResetCreditInfo | None = None
    failed: bool = False


@dataclass
class LoginCredentials:
    email: str = ""
    password: str = field(default="", repr=False)
    totp_secret: str = field(default="", repr=False)

    @property
    def has_password(self) -> bool:
        return bool(self.email and self.password)

    def validate(self) -> None:
        if self.email and ("@" not in self.email or any(c.isspace() for c in self.email)):
            raise ValueError("登录邮箱格式无效。")
        if self.totp_secret:
            import base64
            try:
                secret = self.totp_secret
                decoded = base64.b32decode(secret + "=" * (-len(secret) % 8))
                if len(decoded) < 10:
                    raise ValueError
            except (ValueError, TypeError) as exc:
                raise ValueError("2FA 密钥必须是有效的 Base32 验证器密钥。") from exc

    @classmethod
    def from_dict(cls, values: dict[str, str]) -> "LoginCredentials":
        return cls(
            email=values.get("email", "").strip(),
            password=values.get("password", ""),
            totp_secret="".join(values.get("totp_secret", "").split()).upper().rstrip("="),
        )
