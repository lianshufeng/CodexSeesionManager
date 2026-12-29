from __future__ import annotations

import os
import json
import math
from hashlib import sha256
from concurrent.futures import Future, ThreadPoolExecutor, wait
from datetime import datetime, timedelta, timezone
import re
import socket
import subprocess
import shutil
import sys
import tempfile
import time
from uuid import uuid4
import tkinter as tk
import tkinter.font as tkfont
import webbrowser
import zipfile
from dataclasses import dataclass, replace
from queue import Empty, Queue
from pathlib import Path
from threading import Event, Lock, Thread
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener, urlopen

import pystray
import psutil
from PIL import Image

from app.version import APP_VERSION
from app.services.platform_update import select_asset, start_mac_update
from app.services.auth_login_service import AuthLoginResult, AuthLoginService
from app.services.auth_sync_service import AuthFileRow, AuthSyncService
from app.services.auth_cooldown_service import AuthCooldownService
from app.services.app_config_service import AppConfig, AppConfigService
from app.services.auth_token_refresh_service import AuthTokenRefreshResult, AuthTokenRefreshService
from app.services.auth_usage_service import QUOTA_REFRESH_FAILED, AuthQuotaItem, AuthUsageService
from app.services.quota_warmup_service import DEFAULT_WARMUP_MODEL, QuotaWarmupService
from app.services.auth_reset_credit_service import AuthResetCreditService
from app.services.cloud_sync_service import CloudSyncConfig, CloudSyncFile, CloudSyncService, CloudSyncVersion
from app.services.low_price_account_service import (
    LowPriceAccount,
    LowPriceAccountService,
    LowPriceProductInfo,
    LowPriceProductVariant,
    LowPriceSellerInfo,
)
from app.models import (CREDENTIAL_TYPE_CODEX_AUTH, CREDENTIAL_TYPE_RELAY_API, RelayConfig,
                        LoadStrategy, CloudSyncAction, ProxyKillReason, ResetCreditResult,
                        ProxyControlMessage, PROXY_ACK_OK, PROXY_ACK_YES, PROXY_ACK_NO,
                        FIRST_TEXT_TIMEOUT_SECONDS, RESPONSE_PROGRESS_TIMEOUT_SECONDS,
                        RESPONSE_PROGRESS_TIMEOUT_MIN_SECONDS, RESPONSE_PROGRESS_TIMEOUT_MAX_SECONDS)
from app.services.relay_config_service import RelayConfigService
from app.services.codex_local_config_service import CodexLocalConfigService
from app.services.packaged_app_launch_service import activate_packaged_app, packaged_app_id
from app.services.codex_retry_service import CodexRetryService
from app.services.app_server_mqtt_service import AppServerMqttService
from app.services.quota_recovery_service import QuotaRecoveryService
from app.ui.app_server_mqtt_window import AppServerMqttWindow
from app.utils.path_utils import app_root, data_root
from tkinter import messagebox, ttk

from app.services.proxy_service import ProxyConfig, ProxyService
from app.services.timezone_proxy_service import TimezoneProxyService
from app.services.timezone_rewrite_service import COMMON_TIMEZONES, DEFAULT_TIMEZONE, validate_timezone
from app.services.language_rewrite_service import COMMON_LANGUAGES, DEFAULT_LANGUAGE, validate_language
from app.services.tray_service import RecoverableTrayIcon
from app.services.token_history_service import TokenHistoryService
from app.ui.token_history_window import TokenHistoryWindow
from app.ui.login_credentials_dialog import edit_login_credentials, show_login_credentials
from app.models import LoginCredentials


_AUTO_LOAD_MISMATCH_WINDOW_SECONDS = 60.0
_QUOTA_DROP_EPSILON = 0.01
_QUOTA_DROP_GRACE_SECONDS = 10.0
_TURN_RETRY_QUOTA_WINDOW_SECONDS = 75.0
_TRAY_ICON_TIP = "Codex 账户管理"
_TRAY_ICON_MAX_ROWS = 4
_TRAY_ICON_MAX_TIP_LENGTH = 120
_TRAY_WATCHDOG_INTERVAL_MS = 10000
_CHINA_TIMEZONE = timezone(timedelta(hours=8))
_LATEST_RELEASE_API_URL = "https://api.github.com/repos/lianshufeng/CodexSeesionManager/releases/latest"
_RELEASES_URL = "https://github.com/lianshufeng/CodexSeesionManager/releases"
_UPDATE_CHUNK_SIZE = 1024 * 256
_UPDATES_DIR_NAME = ".updates"
_UPDATE_EXTRACT_DIR_NAME = "extracted"
_UPDATE_SCRIPT_NAME = "apply_update.bat"
_LOW_PRICE_FETCH_PAGE_COUNT = 8
_IDLE_TOKEN_SPEED_TEXT = "0.0 token/s"
_WINDOW_STATE_WITHDRAWN = "withdrawn"


@dataclass
class CodexInstallRow:
    name: str
    path: str
    display_path: str
    size: str
    version: str


@dataclass
class CodexProcessRow:
    pid: int
    name: str
    children: list["CodexProcessRow"]


class ProxyWindow:
    def __init__(self, root: tk.Tk, remote_port: int | None = None, *, ui_check=False) -> None:
        self.root = root
        self.config_service = AppConfigService()
        loaded_config = self.config_service.load()
        self._startup_auto_start_codex = loaded_config is not None and loaded_config.auto_start_codex
        self.auto_start_codex_var = tk.BooleanVar(value=self._startup_auto_start_codex)
        self._round_robin = loaded_config is not None and loaded_config.round_robin
        self.round_robin_var = tk.BooleanVar(value=self._round_robin)
        self._round_robin_recovery = {}
        self._first_text_timeout_enabled = loaded_config is not None and loaded_config.first_text_timeout
        self._first_text_disabled_at = 0.0
        self.first_text_timeout_var = tk.BooleanVar(value=self._first_text_timeout_enabled)
        self._first_text_delays: dict[str, tuple[float, str, float | None]] = {}
        auto_retry_enabled = loaded_config.auto_retry if loaded_config is not None else False
        self.codex_retry_service = CodexRetryService(port=remote_port, enabled=auto_retry_enabled)
        self._app_server_mqtt = AppServerMqttService()
        self._app_server_mqtt_window: AppServerMqttWindow | None = None
        self.service = ProxyService()
        if sys.platform == "darwin":
            self.service.config.host = "127.0.0.1"
            self.service.config.use_upstream_proxy = False
        self._timezone_proxies: list[TimezoneProxyService] = []
        self._timezone_launch_busy = False
        self._timezone_launch_cancel = Event()
        if loaded_config is not None:
            self.service.config.port = loaded_config.port
            self.service.config.upstream_proxy = loaded_config.upstream_proxy
            self.service.config.use_upstream_proxy = loaded_config.use_upstream_proxy
        self.auth_sync_service = AuthSyncService()
        self.auth_login_service = AuthLoginService(self.auth_sync_service)
        self._auth_login_busy = False
        self._login_credentials_window = None
        self.auth_token_refresh_service = AuthTokenRefreshService(self.auth_sync_service)
        self.auth_usage_service = AuthUsageService(self.auth_sync_service)
        self.quota_warmup_service = QuotaWarmupService(self.auth_sync_service, self.auth_usage_service)
        self.auth_reset_credit_service = AuthResetCreditService(self.auth_sync_service)
        self._reset_credit_busy = False
        self.relay_config_service = RelayConfigService()
        self.codex_local_config_service = CodexLocalConfigService()
        self.low_price_account_service = LowPriceAccountService()
        self.root.title("Codex 账户管理工具")
        self.root.minsize(1040, 660)
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self.root.bind("<Escape>", lambda _event: self._on_close())

        self.port_var = tk.StringVar(value=str(self.service.config.port))
        self.timezone_override_var = tk.BooleanVar(
            value=loaded_config.timezone_override if loaded_config is not None else True)
        self.timezone_name_var = tk.StringVar(
            value=loaded_config.timezone_name if loaded_config is not None else DEFAULT_TIMEZONE)
        self.language_override_var = tk.BooleanVar(
            value=loaded_config.language_override if loaded_config is not None else True)
        self.language_name_var = tk.StringVar(
            value=loaded_config.language_name if loaded_config is not None else DEFAULT_LANGUAGE)
        self.upstream_proxy_var = tk.StringVar(value=self.service.config.upstream_proxy)
        self.use_upstream_proxy_var = tk.BooleanVar(value=self.service.config.use_upstream_proxy)
        self.cloud_s3_address_var = tk.StringVar(
            value=loaded_config.cloud_s3_address if loaded_config is not None else ""
        )
        self.cloud_bucket_name_var = tk.StringVar(
            value=loaded_config.cloud_bucket_name if loaded_config is not None else ""
        )
        self.cloud_account_var = tk.StringVar(value=loaded_config.cloud_account if loaded_config is not None else "")
        self.cloud_password_var = tk.StringVar(value=loaded_config.cloud_password if loaded_config is not None else "")
        self._rows_by_item: dict[str, CodexInstallRow] = {}
        self._launch_buttons: dict[str, ttk.Button] = {}
        self._install_tree_wrap: ttk.Frame | None = None
        self._refresh_launch_buttons_after_id: str | None = None
        self._install_refresh_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="install-refresh")
        self._pending_install_refreshes = 0
        self._auth_rows_by_item: dict[str, AuthFileRow | RelayConfig] = {}
        self._tooltip: tk.Toplevel | None = None
        self._tooltip_label: ttk.Label | None = None
        self._auth_menu: tk.Menu | None = None
        self._auth_load_strategy_menu: tk.Menu | None = None
        self._auth_load_strategy_var = tk.StringVar(value=LoadStrategy.NORMAL)
        self._auto_load_lock = Lock()
        self._auth_cooldown = AuthCooldownService()
        self._proxy_lock = Lock()
        auto_load_enabled = loaded_config.auto_load if loaded_config is not None else True
        self.auto_load_var = tk.BooleanVar(value=auto_load_enabled)
        self.auto_retry_var = tk.BooleanVar(value=auto_retry_enabled)
        quota_warmup_enabled = loaded_config.quota_warmup if loaded_config is not None else False
        self.quota_warmup_var = tk.BooleanVar(value=quota_warmup_enabled)
        self.quota_warmup_model_var = tk.StringVar(
            value=loaded_config.quota_warmup_model if loaded_config is not None else DEFAULT_WARMUP_MODEL)
        self.auto_reset_credit_var = tk.BooleanVar(
            value=loaded_config.auto_reset_credit if loaded_config is not None else False)
        self.auth_reset_credit_service.set_auto_use_enabled(self.auto_reset_credit_var.get())
        self._active_credential_type = (
            loaded_config.active_credential_type if loaded_config is not None else CREDENTIAL_TYPE_CODEX_AUTH
        )
        self._active_credential_id = loaded_config.active_credential_id if loaded_config is not None else ""
        self._relay_previous_model_provider_line = (
            loaded_config.relay_previous_model_provider_line if loaded_config is not None else ""
        )
        if (
            self._active_credential_type == CREDENTIAL_TYPE_RELAY_API
            and self.relay_config_service.get_relay(self._active_credential_id) is None
        ):
            self._active_credential_type = CREDENTIAL_TYPE_CODEX_AUTH
            self._active_credential_id = ""
        self._auto_load_check: ttk.Checkbutton | None = None
        self._auto_retry_check: ttk.Checkbutton | None = None
        self._quota_warmup_check: ttk.Checkbutton | None = None
        self._quota_warmup_model_entry: ttk.Entry | None = None
        self._auto_load_enabled = auto_load_enabled
        self._use_upstream_proxy = self.service.config.use_upstream_proxy
        self._upstream_proxy = self.service.config.upstream_proxy
        self._auto_load_target_refresh_token = ""
        self._auto_load_target_access_token = ""
        self._auto_load_target_account_id = ""
        self._last_model_refresh_token = ""
        self._last_used_access_token = ""
        self._proxy_kill_pending = False
        self._proxy_kill_pending_access_token = ""
        self._proxy_kill_pending_used_access_token = ""
        self._proxy_kill_pending_reason = ProxyKillReason.NONE
        self._proxy_kill_next_allowed_at = 0.0
        self._proxy_kill_attempt_in_flight = False
        self._manual_proxy_kill_pending = False
        self._correct_traffic_button: ttk.Button | None = None
        self._correct_traffic_refreshing = False
        self._clean_auth_button: ttk.Button | None = None
        self._clean_auth_refreshing = False
        self._update_auth_button: ttk.Button | None = None
        self._refresh_tokens_button: ttk.Button | None = None
        self._refresh_tokens_running = False
        self._auth_switch_running = False
        self._low_price_window: tk.Toplevel | None = None
        self._low_price_tree: ttk.Treeview | None = None
        self._low_price_refresh_button: ttk.Button | None = None
        self._low_price_search_var = tk.StringVar(value="")
        self._low_price_search_status_var = tk.StringVar(value="")
        self._low_price_search_var.trace_add("write", self._on_low_price_search_changed)
        self._low_price_refreshing = False
        self._low_price_refresh_generation = 0
        self._low_price_items_by_product_id: dict[str, LowPriceAccount] = {}
        self._low_price_product_id_by_item: dict[str, str] = {}
        self._low_price_item_by_product_id: dict[str, str] = {}
        self._low_price_titles_by_item: dict[str, str] = {}
        self._low_price_details_by_item: dict[str, str] = {}
        self._low_price_details_by_product_id: dict[str, str] = {}
        self._low_price_seller_info_by_product_id: dict[str, LowPriceSellerInfo] = {}
        self._low_price_seller_info_inflight: set[str] = set()
        self._low_price_seller_info_updated: set[str] = set()
        self._low_price_seller_info_lock = Lock()
        self._low_price_seller_info_executor = ThreadPoolExecutor(max_workers=5, thread_name_prefix="low-price-seller")
        self._low_price_visible_update_after_id: str | None = None
        self._correct_traffic_after_id: str | None = None
        self._auto_load_target_selected_at = 0.0
        self._quota_priority_by_refresh_token: dict[str, float] = {}
        self._expected_retry_quota_drops: dict[str, float] = {}
        self._auto_load_control_stop = Event()
        self._auto_load_control_socket: socket.socket | None = None
        self._auto_load_control_port = 0 if ui_check else self._start_auto_load_control_server()
        self._proxy_restart_lock = Lock()
        self._proxy_restart_pending = False
        self._port_entry: ttk.Entry | None = None
        self._upstream_entry: ttk.Entry | None = None
        self._traffic_status_var = tk.StringVar(value="上行: 0  下行: 0")
        self._token_speed_var = tk.StringVar(value=_IDLE_TOKEN_SPEED_TEXT)
        self._token_speed_updated_at = 0.0
        self._token_history_service = TokenHistoryService(data_root() / "data" / "token_speed.sqlite3", metric="response_content_tokens_v1")
        self._token_history_window: TokenHistoryWindow | None = None
        self._token_speed_value = 0.0
        self._service_status_var = tk.StringVar(value="正在准备代理服务…")
        self._version_var = tk.StringVar(value=f"版本: {APP_VERSION}")
        self._update_status_var = tk.StringVar(value="")
        self._check_update_button: ttk.Button | None = None
        self._cloud_storage_window: tk.Toplevel | None = None
        self._cloud_sync_tree: ttk.Treeview | None = None
        self._cloud_sync_refresh_button: ttk.Button | None = None
        self._cloud_sync_upload_button: ttk.Button | None = None
        self._cloud_sync_pull_button: ttk.Button | None = None
        self._cloud_sync_delete_button: ttk.Button | None = None
        self._cloud_sync_versions_by_item: dict[str, CloudSyncVersion] = {}
        self._cloud_sync_running = False
        self._cloud_sync_config_vars: tuple[tk.StringVar, tk.StringVar, tk.StringVar, tk.StringVar] | None = None
        self._cloud_sync_config_trace_enabled = True
        self._cloud_file_window: tk.Toplevel | None = None
        self._cloud_file_tree: ttk.Treeview | None = None
        self._cloud_file_delete_button: ttk.Button | None = None
        self._cloud_file_refresh_button: ttk.Button | None = None
        self._cloud_file_version: CloudSyncVersion | None = None
        self._cloud_file_key_by_item: dict[str, str] = {}
        self._cloud_file_prefix_by_item: dict[str, str] = {}
        self._cloud_file_running = False
        self._checking_update = False
        self._downloading_update = False
        self._traffic_refresh_pending = False
        self._quota_refresh_pending = False
        self._ui_queue: Queue[Callable[[], None]] = Queue()
        self._closing = False
        self.quota_recovery_service = QuotaRecoveryService(
            self.correct_traffic, self._continue_after_quota_error, self._log_quota_recovery,
        )
        self.quota_recovery_service.set_enabled(auto_retry_enabled)
        self._app_server_mqtt.set_protocol_callback(
            self._observe_quota_recovery_protocol,
        )
        self._last_install_rows_signature: tuple[tuple[str, str, str, str], ...] | None = None
        self._last_auth_rows_signature: tuple[
            tuple[bool, bool, bool, str, str, str, str, str, str, int], ...
        ] | None = None
        self._tray_icon_visible = False
        self._tray_icon: pystray.Icon | None = None

        self._build_ui()
        if ui_check:
            self._token_history_service.stop()
            self._low_price_seller_info_executor.shutdown(wait=False, cancel_futures=True)
            return
        self._cleanup_old_update_files()
        self.root.after(50, self._drain_ui_queue)
        self.root.after(_TRAY_WATCHDOG_INTERVAL_MS, self._tray_icon_watchdog)
        self.root.after(1000, self._tick_token_speed)
        self.auth_login_service.set_result_callback(
            lambda result, error: self._post_ui(
                lambda value=result, message=error, session_id=self.auth_login_service.session_id:
                    self._finish_update_auth(value, message, session_id)
            )
        )
        self.auth_sync_service.set_change_callback(
            lambda: self._post_ui(self._schedule_refresh_auth_files)
        )
        self.auth_usage_service.set_change_callback(lambda: self._post_ui(self._schedule_refresh_auth_files))
        self.auth_usage_service.set_quota_change_callback(
            lambda: (
                self._post_ui(self._schedule_quota_refresh_auth_files),
                self._post_ui(self._recompute_auto_load_target),
            )
        )
        self.auth_usage_service.set_proxy_provider(self._get_proxy_for_usage_request)
        self.quota_warmup_service.set_proxy_provider(self._get_proxy_for_usage_request)
        self.quota_warmup_service.set_change_callback(lambda: self._post_ui(self._schedule_refresh_auth_files))
        self.auth_reset_credit_service.set_proxy_provider(self._get_proxy_for_usage_request)
        self.auth_reset_credit_service.set_auto_use_callback(self.auth_usage_service.request_refresh)
        self.auth_reset_credit_service.set_change_callback(
            lambda: self._post_ui(self._refresh_reset_credit_display)
        )
        self.auth_sync_service.start()
        self.auth_usage_service.start()
        self.auth_reset_credit_service.start()
        self.codex_retry_service.start()
        self._center_window(1040, 660)
        self._load_or_probe_initial_config(loaded_config is not None)
        self._sync_proxy_config_cache()
        self._set_config_editable(True)
        self.refresh_all()
        self.root.after(1000, self._tick_reset_credit_countdown)
        self._refresh_credential_mode_state()
        self.quota_warmup_service.start()
        self._recompute_auto_load_target()
        self._add_tray_icon()
        self.root.after(500, self._auto_start_with_certificate_check)

    def _build_ui(self) -> None:
        main = ttk.Frame(self.root, padding=14)
        main.pack(fill="both", expand=True)

        top = ttk.Frame(main)
        top.pack(fill="x")

        port_row = ttk.Frame(top)
        port_row.pack(side="left", anchor="w")
        ttk.Label(port_row, text="监听端口").pack(side="left")
        self._port_entry = ttk.Entry(port_row, textvariable=self.port_var, width=10)
        self._port_entry.pack(side="left", padx=(8, 0))

        upstream_row = ttk.Frame(main)
        upstream_row.pack(fill="x", pady=(8, 0))
        ttk.Checkbutton(
            upstream_row,
            text="二级代理",
            variable=self.use_upstream_proxy_var,
            command=self._on_use_upstream_proxy_toggled,
        ).pack(side="left")
        self._upstream_entry = ttk.Entry(upstream_row, textvariable=self.upstream_proxy_var, width=28)
        self._upstream_entry.pack(side="left", padx=(8, 0))
        # 二级代理地址修改后，在输入完成时立即应用到运行中的代理。
        self._upstream_entry.bind("<FocusOut>", self._on_upstream_proxy_edited)
        self._upstream_entry.bind("<Return>", self._on_upstream_proxy_edited)

        self._timezone_override_check = ttk.Checkbutton(
            upstream_row, text="时区覆盖", variable=self.timezone_override_var,
            command=self._on_timezone_edited,
        )
        self._timezone_override_check.pack(side="left", padx=(16, 0))
        self._timezone_combo = ttk.Combobox(
            upstream_row, textvariable=self.timezone_name_var, values=COMMON_TIMEZONES, width=23,
            state=tk.NORMAL if self.timezone_override_var.get() else tk.DISABLED,
        )
        self._timezone_combo.pack(side="left", padx=(8, 0))
        self._timezone_combo.bind("<<ComboboxSelected>>", self._on_timezone_edited)
        self._timezone_combo.bind("<FocusOut>", self._on_timezone_edited)
        self._timezone_combo.bind("<Return>", self._on_timezone_edited)
        self._bind_widget_tooltip(self._timezone_combo, "覆盖模型时区。")

        self._language_override_check = ttk.Checkbutton(
            upstream_row, text="语言覆盖", variable=self.language_override_var,
            command=self._on_timezone_edited,
        )
        self._language_override_check.pack(side="left", padx=(16, 0))
        self._language_combo = ttk.Combobox(
            upstream_row, textvariable=self.language_name_var, values=COMMON_LANGUAGES, width=10,
            state=tk.NORMAL if self.language_override_var.get() else tk.DISABLED,
        )
        self._language_combo.pack(side="left", padx=(8, 0))
        self._language_combo.bind("<<ComboboxSelected>>", self._on_timezone_edited)
        self._language_combo.bind("<FocusOut>", self._on_timezone_edited)
        self._language_combo.bind("<Return>", self._on_timezone_edited)
        self._bind_widget_tooltip(self._language_combo, "覆盖请求语言。")

        actions = ttk.Frame(top)
        actions.pack(side="right", anchor="e")
        self._diagnose_button = ttk.Button(actions, text="诊断", width=5, command=self._diagnose)
        self._diagnose_button.pack(side="right", padx=(8, 0))

        cloud_button = ttk.Button(actions, text="☁", width=3, command=self.open_cloud_storage_window)
        cloud_button.pack(side="right", padx=(8, 0))
        self._check_update_button = ttk.Button(actions, text="↻", width=3, command=self.check_for_updates)
        self._check_update_button.pack(side="right", padx=(8, 0))
        ttk.Button(actions, text="一键安装证书", command=self.install_certificate).pack(side="right")
        self.toggle_button = ttk.Button(actions, text="一键启动服务器", command=self.toggle_server)
        self.toggle_button.pack(side="right", padx=(0, 8))
        self._bind_widget_tooltip(
            cloud_button,
            "云同步",
        )
        self._bind_widget_tooltip(
            self._check_update_button,
            "检查更新",
        )

        tables = ttk.Frame(main)
        tables.pack(fill="both", expand=True, pady=(12, 0))

        table_frame = ttk.LabelFrame(tables, text="安装项", padding=8)
        table_frame.pack(fill="x")

        ttk.Label(table_frame, textvariable=self._service_status_var).pack(anchor="w")

        install_actions = ttk.Frame(table_frame)
        install_actions.pack(fill="x")
        self._install_refresh_button = ttk.Button(install_actions, text="刷新", command=self.refresh_all)
        self._install_refresh_button.pack(side="right")
        ttk.Button(install_actions, text="结束进程", command=self.kill_codex_processes).pack(side="right", padx=(0, 8))
        ttk.Button(install_actions, text="远程服务", command=self._open_app_server_mqtt).pack(side="right", padx=(0, 8))
        timeout_check = ttk.Checkbutton(install_actions, text="超时冷却", variable=self.first_text_timeout_var,
                                        command=self._on_first_text_timeout_toggled)
        timeout_check.pack(side="right", padx=(0, 8))
        self._bind_widget_tooltip(timeout_check, (
            f"模型开始响应后，等待首段文字超过 {FIRST_TEXT_TIMEOUT_SECONDS} 秒时，当前账号进入冷却。"
            f"等待模型响应进度的期限在 {RESPONSE_PROGRESS_TIMEOUT_MIN_SECONDS} 到 "
            f"{RESPONSE_PROGRESS_TIMEOUT_MAX_SECONDS} 秒之间动态调整，样本不足时用 "
            f"{RESPONSE_PROGRESS_TIMEOUT_SECONDS} 秒。达到期限后可换用本轮尚未尝试的账号。"
            f"等待 {FIRST_TEXT_TIMEOUT_SECONDS} 秒仍无响应进度时，有近期出字正常的备选账号可提前换一次。"
            "有可用备选账号时，先换号，再断开可单独结束的超时连接。"
        ))
        round_robin_check = ttk.Checkbutton(
            install_actions, text="轮询策略", variable=self.round_robin_var, command=self._on_round_robin_toggled,
        )
        round_robin_check.pack(side="right", padx=(0, 8))
        self._bind_widget_tooltip(round_robin_check, "自动负载开启时，每个可用账号轮流处理一个新轮次。")
        ttk.Checkbutton(
            install_actions, text="自动启动 Codex", variable=self.auto_start_codex_var,
            command=self._persist_config,
        ).pack(side="right", padx=(0, 8))

        tree_wrap = ttk.Frame(table_frame)
        tree_wrap.pack(fill="x", pady=(6, 0))
        self._install_tree_wrap = tree_wrap

        columns = ("name", "path", "size", "version", "action")
        style = ttk.Style()
        style.configure("Install.Treeview", rowheight=32)
        self.tree = ttk.Treeview(
            tree_wrap,
            columns=columns,
            show="headings",
            selectmode="none",
            height=4,
            style="Install.Treeview",
        )
        self.tree.heading("name", text="名称")
        self.tree.heading("path", text="路径")
        self.tree.heading("size", text="大小")
        self.tree.heading("version", text="版本")
        self.tree.heading("action", text="操作")
        self.tree.column("name", width=100, anchor="w", stretch=False)
        self.tree.column("path", width=420, anchor="w", stretch=True)
        self.tree.column("size", width=90, anchor="center", stretch=False)
        self.tree.column("version", width=100, anchor="center", stretch=False)
        self.tree.column("action", width=82, anchor="center", stretch=False)
        self.tree.bind("<Button-1>", self._on_tree_click)
        self.tree.bind("<Motion>", self._on_tree_motion)
        self.tree.bind("<Leave>", lambda _event: self._hide_tooltip())
        self.tree.bind("<Configure>", lambda _event: self._schedule_refresh_launch_buttons())
        tree_wrap.bind("<Configure>", lambda _event: self._schedule_refresh_launch_buttons())

        y_scroll = ttk.Scrollbar(
            tree_wrap,
            orient="vertical",
            command=lambda *args: (self.tree.yview(*args), self._schedule_refresh_launch_buttons()),
        )
        self.tree.configure(
            yscrollcommand=lambda first, last: (y_scroll.set(first, last), self._schedule_refresh_launch_buttons())
        )
        self.tree.grid(row=0, column=0, sticky="nsew")
        y_scroll.grid(row=0, column=1, sticky="ns")
        tree_wrap.rowconfigure(0, weight=1)
        tree_wrap.columnconfigure(0, weight=1)

        auth_frame = ttk.LabelFrame(tables, text="连接配置 - 双击切换", padding=8)
        auth_frame.pack(fill="both", expand=True, pady=(10, 0))

        auth_options = ttk.Frame(auth_frame)
        auth_options.pack(fill="x", pady=(0, 6))
        self._auto_load_check = ttk.Checkbutton(
            auth_options,
            text="自动负载",
            variable=self.auto_load_var,
            command=self._on_auto_load_toggled,
        )
        self._auto_load_check.pack(side="left")
        self._auto_retry_check = ttk.Checkbutton(
            auth_options,
            text="自动重试",
            variable=self.auto_retry_var,
            command=self._on_auto_retry_toggled,
        )
        self._auto_retry_check.pack(side="left", padx=(8, 0))
        self._bind_widget_tooltip(
            self._auto_retry_check,
            "收到暂停通知后等待 1 秒自动继续。远程服务已连接时，额度不足会触发矫正流量，并在 5 秒倒计时结束后恢复执行。",
        )
        quota_warmup_check = ttk.Checkbutton(
            auth_options,
            text="额度预热",
            variable=self.quota_warmup_var,
            command=self._on_quota_warmup_toggled,
        )
        quota_warmup_check.pack(side="left", padx=(8, 0))
        self._quota_warmup_check = quota_warmup_check
        self._bind_widget_tooltip(quota_warmup_check, "优先使用高额度账号；后台错峰发送简短预热请求，确认窗口启动后停止。")
        ttk.Label(auth_options, text="预热模型：").pack(side="left", padx=(8, 0))
        self._quota_warmup_model_entry = ttk.Entry(auth_options, textvariable=self.quota_warmup_model_var, width=17)
        self._quota_warmup_model_entry.pack(side="left")
        self._quota_warmup_model_entry.bind("<FocusOut>", self._on_quota_warmup_model_edited)
        self._quota_warmup_model_entry.bind("<Return>", self._on_quota_warmup_model_edited)
        self._bind_widget_tooltip(self._quota_warmup_model_entry, "设置额度预热模型。")
        auto_reset_credit_check = ttk.Checkbutton(
            auth_options, text="到期自动用卡", variable=self.auto_reset_credit_var,
            command=self._on_auto_reset_credit_toggled)
        auto_reset_credit_check.pack(side="left", padx=(8, 0))
        self._bind_widget_tooltip(
            auto_reset_credit_check,
            "到期前3分钟内自动用卡。")
        auth_actions = ttk.Frame(auth_options)
        auth_actions.pack(side="right", padx=(12, 0))
        self._correct_traffic_button = ttk.Button(auth_actions, text="矫正流量", width=0, command=self.correct_traffic)
        self._correct_traffic_button.pack(side="right")
        self._clean_auth_button = ttk.Button(auth_actions, text="清理授权", width=0, command=self.clean_auth_files)
        self._clean_auth_button.pack(side="right", padx=(0, 8))
        self._add_relay_button = ttk.Button(auth_actions, text="添加中转站", width=0, command=self._add_relay_config)
        self._add_relay_button.pack(side="right", padx=(0, 8))
        self._update_auth_button = ttk.Button(auth_actions, text="更新授权", width=0, command=self.update_auth)
        self._update_auth_button.pack(side="right", padx=(0, 8))
        low_price_button = ttk.Button(auth_actions, text="低价购号", width=0, command=self.open_low_price_window)
        low_price_button.pack(side="right", padx=(0, 8))
        self._refresh_tokens_button = ttk.Button(auth_actions, text="一键刷新令牌", width=0, command=self.refresh_all_tokens)
        self._refresh_tokens_button.pack(side="right", padx=(0, 8))
        self._bind_widget_tooltip(
            low_price_button,
            "查看低价账号",
        )
        self._bind_widget_tooltip(
            self._refresh_tokens_button,
            "遍历授权文件并刷新访问令牌",
        )
        self._bind_widget_tooltip(
            self._update_auth_button,
            "更新授权文件",
        )
        self._bind_widget_tooltip(
            self._clean_auth_button,
            "清理同账户重复授权",
        )

        auth_wrap = ttk.Frame(auth_frame)
        auth_wrap.pack(fill="both", expand=True)

        auth_columns = (
            "currentMark",
            "loadMark",
            "cooldown",
            "sourceType",
            "loadStrategy",
            "email",
            "firstTextDelay",
            "quotaRefreshTime",
            "quota",
            "planType",
            "resetCreditExpiry",
        )
        self.auth_tree = ttk.Treeview(auth_wrap, columns=auth_columns, show="headings", selectmode="browse", height=5)
        self.auth_tree.heading("currentMark", text="当前")
        self.auth_tree.heading("loadMark", text="负载")
        self.auth_tree.heading("cooldown", text="冷却")
        self.auth_tree.heading("sourceType", text="来源")
        self.auth_tree.heading("loadStrategy", text="策略")
        self.auth_tree.heading("email", text="邮箱")
        self.auth_tree.heading("firstTextDelay", text="延迟")
        self.auth_tree.heading("quotaRefreshTime", text="额度刷新时间")
        self.auth_tree.heading("quota", text="额度(5h/7d)")
        self.auth_tree.heading("planType", text="类型")
        self.auth_tree.heading("resetCreditExpiry", text="重置卡到期")
        self.auth_tree.column("currentMark", width=46, anchor="center", stretch=False)
        self.auth_tree.column("loadMark", width=46, anchor="center", stretch=False)
        self.auth_tree.column("cooldown", width=60, anchor="center", stretch=False)
        self.auth_tree.column("sourceType", width=76, anchor="center", stretch=False)
        self.auth_tree.column("loadStrategy", width=58, anchor="center", stretch=False)
        self.auth_tree.column("email", width=170, anchor="w", stretch=True)
        self.auth_tree.column("firstTextDelay", width=132, anchor="center", stretch=False)
        self.auth_tree.column("quotaRefreshTime", width=132, anchor="center", stretch=False)
        self.auth_tree.column("quota", width=106, anchor="center", stretch=False)
        self.auth_tree.column("planType", width=54, anchor="center", stretch=False)
        self.auth_tree.column("resetCreditExpiry", width=125, anchor="center", stretch=False)
        self.auth_tree.bind("<Double-1>", self._on_auth_tree_double_click)
        self.auth_tree.bind("<Button-3>", self._on_auth_tree_right_click)
        if sys.platform == "darwin":
            self.auth_tree.bind("<Button-2>", self._on_auth_tree_right_click)
            self.auth_tree.bind("<Control-Button-1>", self._on_auth_tree_right_click)
        self.auth_tree.bind("<Delete>", self._on_auth_tree_delete_key)
        self.auth_tree.bind("<KP_Delete>", self._on_auth_tree_delete_key)
        self.auth_tree.bind("<Motion>", self._on_auth_tree_motion)
        self.auth_tree.bind("<Leave>", lambda _event: self._hide_tooltip())
        self._auth_menu = tk.Menu(self.root, tearoff=0)
        self._auth_menu.add_command(label="切换", command=self._activate_selected_auth_row)
        self._auth_menu.add_command(label="删除", command=self._delete_selected_auth_row)
        self._auth_menu.add_command(label="备注", command=self._edit_selected_auth_note)
        self._auth_menu.add_command(label="编辑中转站", command=self._edit_selected_relay)
        self._auth_load_strategy_menu = tk.Menu(self._auth_menu, tearoff=0)
        self._auth_load_strategy_menu.add_radiobutton(
            label="正常",
            variable=self._auth_load_strategy_var,
            value=LoadStrategy.NORMAL,
            command=lambda: self._set_selected_auth_load_strategy(LoadStrategy.NORMAL),
        )
        self._auth_load_strategy_menu.add_radiobutton(
            label="优先",
            variable=self._auth_load_strategy_var,
            value=LoadStrategy.PRIORITY,
            command=lambda: self._set_selected_auth_load_strategy(LoadStrategy.PRIORITY),
        )
        self._auth_load_strategy_menu.add_radiobutton(
            label="禁用",
            variable=self._auth_load_strategy_var,
            value=LoadStrategy.DISABLED,
            command=lambda: self._set_selected_auth_load_strategy(LoadStrategy.DISABLED),
        )
        self._auth_menu.add_cascade(label="负载策略", menu=self._auth_load_strategy_menu)
        self._auth_menu.add_command(label="使用重置卡", command=self._use_selected_reset_credit)
        self._auth_menu.add_command(label="登录凭据", command=self._edit_selected_login_credentials)
        self._auth_menu.add_command(label="更新此账号授权", command=self.update_auth)
        self._auth_menu.add_command(label="取消授权登录", command=self.auth_login_service.cancel_login)

        auth_scroll = ttk.Scrollbar(auth_wrap, orient="vertical", command=self.auth_tree.yview)
        self.auth_tree.configure(yscrollcommand=auth_scroll.set)
        self.auth_tree.grid(row=0, column=0, sticky="nsew")
        auth_scroll.grid(row=0, column=1, sticky="ns")
        auth_wrap.rowconfigure(0, weight=1)
        auth_wrap.columnconfigure(0, weight=1)

        traffic_frame = ttk.Frame(main)
        traffic_frame.pack(fill="x", pady=(8, 0))
        ttk.Label(traffic_frame, textvariable=self._version_var).pack(side="left")
        ttk.Label(traffic_frame, textvariable=self._update_status_var).pack(side="left", padx=(12, 0))
        ttk.Label(traffic_frame, textvariable=self._traffic_status_var).pack(side="right")
        speed_label = ttk.Label(traffic_frame, textvariable=self._token_speed_var, cursor="hand2")
        speed_label.pack(side="right", padx=(12, 12))
        speed_label.bind("<Button-1>", lambda _: self._show_token_history())
        self._bind_widget_tooltip(speed_label, "点击查看输出速度历史")

    def _center_window(self, width: int, height: int) -> None:
        self.root.update_idletasks()
        screen_width = self.root.winfo_screenwidth()
        screen_height = self.root.winfo_screenheight()
        x = (screen_width - width) // 2
        y = (screen_height - height) // 2
        self.root.geometry(f"{width}x{height}+{x}+{y}")

    def _center_child_window(self, window: tk.Toplevel, width: int, height: int) -> None:
        self.root.update_idletasks()
        window.update_idletasks()
        root_x = self.root.winfo_rootx()
        root_y = self.root.winfo_rooty()
        root_width = self.root.winfo_width()
        root_height = self.root.winfo_height()
        x = root_x + max((root_width - width) // 2, 0)
        y = root_y + max((root_height - height) // 2, 0)
        window.geometry(f"{width}x{height}+{x}+{y}")

    def _center_child_window_on_screen(self, window: tk.Toplevel, width: int, height: int) -> None:
        self.root.update_idletasks()
        window.update_idletasks()
        screen_width = window.winfo_screenwidth()
        screen_height = window.winfo_screenheight()
        width = min(width, max(screen_width - 40, 320))
        height = min(height, max(screen_height - 80, 240))
        x = max((screen_width - width) // 2, 0)
        y = max((screen_height - height) // 2, 0)
        window.geometry(f"{width}x{height}+{x}+{y}")

    def _bind_dialog_close_keys(self, dialog: tk.Toplevel) -> None:
        def close_dialog(_event: tk.Event | None = None) -> str:
            if dialog.winfo_exists():
                dialog.destroy()
            return "break"

        dialog.bind("<Escape>", close_dialog)
        dialog.bind_all("<Escape>", close_dialog)
        dialog.bind("<Destroy>", lambda _event: dialog.unbind_all("<Escape>"), add="+")

    def _post_ui(self, callback: Callable[[], None]) -> None:
        if self._closing:
            return
        self._ui_queue.put(callback)

    def _drain_ui_queue(self) -> None:
        if self._closing:
            return
        deadline = time.monotonic() + 0.010
        delay = 50
        try:
            while not self._closing:
                callback = self._ui_queue.get_nowait()
                try:
                    callback()
                except Exception as exc:
                    print(f"[ProxyWindow] UI 回调异常: {exc}", flush=True)
                if time.monotonic() >= deadline:
                    delay = 1
                    break
        except Empty:
            pass
        try:
            if not self._closing:
                self.root.after(delay, self._drain_ui_queue)
        except tk.TclError:
            pass

    def _refresh_config(self) -> bool:
        try:
            port = int(self.port_var.get().strip())
        except ValueError:
            messagebox.showerror("端口错误", "请输入有效的端口号。")
            return False
        use_upstream_proxy = self.use_upstream_proxy_var.get()
        upstream_proxy = self.upstream_proxy_var.get().strip()
        if use_upstream_proxy and not upstream_proxy:
            messagebox.showerror("代理错误", "请输入二级代理地址。")
            return False
        self.service.config = ProxyConfig(
            port=port,
            upstream_proxy=upstream_proxy,
            use_upstream_proxy=use_upstream_proxy,
        )
        self._sync_proxy_config_cache()
        self._persist_config()
        return True

    def _prime_default_port(self) -> None:
        try:
            port = self.service.find_available_port()
        except RuntimeError:
            return
        self.port_var.set(str(port))

    def _load_or_probe_initial_config(self, has_config: bool) -> None:
        if has_config:
            return
        self._prime_default_port()
        self._persist_config()

    def _auto_start(self) -> None:
        on_ready = self._auto_launch_codex if self._startup_auto_start_codex else None
        self._startup_auto_start_codex = False
        self.start_server(on_ready=on_ready)

    def _auto_launch_codex(self) -> None:
        self.refresh_all(on_success=self._launch_first_refreshed_install)

    def _launch_first_refreshed_install(self, rows: list[CodexInstallRow]) -> None:
        if rows:
            self._launch_codex(rows[0], automatic=True)

    def _auto_start_with_certificate_check(self) -> None:
        Thread(target=self._auto_start_with_certificate_check_worker, daemon=True).start()

    def _auto_start_with_certificate_check_worker(self) -> None:
        try:
            cert_path = self.service.certificate_files()["cer"]
            if sys.platform == "darwin":
                if not cert_path.exists() or not self.service.is_certificate_installed():
                    self._post_ui(lambda: messagebox.showinfo(
                        "代理证书", "代理启动后，请点击“一键安装证书”，确认当前用户的钥匙串授权。"))
            elif cert_path.exists() and not self.service.is_certificate_installed():
                ok, message = self.service.install_certificate()
                if ok:
                    print(f"[ProxyWindow] 启动时自动安装证书成功: {cert_path}", flush=True)
                else:
                    print(f"[ProxyWindow] 启动时自动安装证书失败: {message}", flush=True)
            elif cert_path.exists():
                print(f"[ProxyWindow] 证书已安装: {cert_path}", flush=True)
            else:
                print(f"[ProxyWindow] 未找到证书文件，跳过自动安装: {cert_path}", flush=True)
        except Exception as exc:
            print(f"[ProxyWindow] 自动检查证书异常: {exc}", flush=True)
        finally:
            self._post_ui(self._auto_start)

    def _auto_start_failed(self, message: str) -> None:
        print("代理未启动")
        self._set_busy(False)
        messagebox.showerror("端口错误", message)

    def _schedule_refresh_auth_files(self) -> None:
        try:
            self._apply_pending_quota_items()
            self._post_ui(self.refresh_auth_files)
        except tk.TclError:
            pass

    def _schedule_quota_refresh_auth_files(self) -> None:
        try:
            if not self._apply_pending_quota_items():
                return
            if self._quota_refresh_pending:
                return
            self._quota_refresh_pending = True
            self._post_ui(self._refresh_quota_table)
        except tk.TclError:
            self._quota_refresh_pending = False

    def _refresh_quota_table(self) -> None:
        self._quota_refresh_pending = False
        try:
            self.refresh_auth_files(update_status=False)
        except tk.TclError:
            pass

    def _apply_pending_quota_items(self) -> bool:
        quota_items = self.auth_usage_service.pop_pending_quota_items()
        if not quota_items:
            return False
        quota_snapshot = self.auth_usage_service.quota_snapshot()
        self._update_quota_drop_state(quota_snapshot)
        self.auth_sync_service.update_usage_cache(
            quota_snapshot,
            self.auth_usage_service.plan_type_snapshot(),
            self.auth_usage_service.user_id_snapshot(),
            self.auth_usage_service.email_snapshot(),
            self.auth_usage_service.quota_refresh_time_5h_snapshot(),
            self.auth_usage_service.quota_refresh_time_7d_snapshot(),
        )
        return True

    def _update_quota_drop_state(self, quota_snapshot: dict[str, str]) -> None:
        current_priorities: dict[str, float] = {}
        dropped_items: list[tuple[str, float, float, str]] = []
        for refresh_token, quota in quota_snapshot.items():
            priority = self._quota_priority(quota)
            if priority < 0:
                continue
            current_priorities[refresh_token] = priority
            previous = self._quota_priority_by_refresh_token.get(refresh_token)
            if previous is None:
                continue
            if priority < previous - _QUOTA_DROP_EPSILON:
                dropped_items.append((refresh_token, previous, priority, quota))

        if not current_priorities:
            return

        quota_drop_message = ""
        target_drop_message = ""
        with self._auto_load_lock:
            self._quota_priority_by_refresh_token.update(current_priorities)
            now = time.monotonic()
            expected = self._expected_retry_quota_drops
            for refresh_token, deadline in tuple(expected.items()):
                if deadline <= now:
                    expected.pop(refresh_token)
            # 一次额度快照可能包含多笔重试，只豁免该账号下一次观测到的下降。
            retry_drops = expected.keys() & {item[0] for item in dropped_items}
            for refresh_token in retry_drops:
                expected.pop(refresh_token)
            if not dropped_items or not self._auto_load_enabled or self._round_robin_enabled():
                return

            target_refresh_token = self._auto_load_target_refresh_token
            if not target_refresh_token:
                return

            if now - self._auto_load_target_selected_at < _QUOTA_DROP_GRACE_SECONDS:
                return

            for refresh_token, previous, current, quota in dropped_items:
                if refresh_token == target_refresh_token:
                    if self._proxy_kill_pending_reason == ProxyKillReason.QUOTA_DROP:
                        self._clear_proxy_kill_pending_locked()
                        target_drop_message = (
                            "[AutoLoad] 当前选举 token 已出现额度下降，取消因额度未命中的断连等待"
                        )
                    continue
                if refresh_token in retry_drops:
                    continue

                state_changed = (
                    not self._proxy_kill_pending
                    or self._proxy_kill_pending_reason != ProxyKillReason.QUOTA_DROP
                    or self._proxy_kill_pending_used_access_token != refresh_token
                    or self._proxy_kill_pending_access_token != target_refresh_token
                )
                self._proxy_kill_pending = True
                self._proxy_kill_pending_reason = ProxyKillReason.QUOTA_DROP
                self._proxy_kill_pending_access_token = target_refresh_token
                self._proxy_kill_pending_used_access_token = refresh_token
                if state_changed:
                    self._proxy_kill_attempt_in_flight = False
                    quota_drop_message = (
                        "[AutoLoad] 额度下降命中非当前选举 token，等待下一次 WebSocket ping/pong 断开旧连接: "
                        f"quota={previous:g}%->{current:g}% raw={quota}"
                    )
                break

        if target_drop_message:
            print(target_drop_message, flush=True)
        if quota_drop_message:
            print(quota_drop_message, flush=True)

    def _on_auto_load_access_token_used(self, access_token: str, usage_scope: str = "") -> None:
        if not self._round_robin_enabled() and usage_scope not in (ProxyControlMessage.TURN_RETRY, ProxyControlMessage.DISCOVERY):
            self._update_proxy_kill_pending_for_used_token(access_token)
        refresh_token = self.auth_sync_service.record_traffic_by_access_token(access_token)
        if not refresh_token:
            return
        if usage_scope == ProxyControlMessage.TURN_RETRY:
            with self._auto_load_lock:
                if self._auto_load_enabled:
                    self._expected_retry_quota_drops[refresh_token] = (
                        time.monotonic() + _TURN_RETRY_QUOTA_WINDOW_SECONDS
                    )
        self._schedule_refresh_traffic()

    def _on_model_auth_used(self, access_token: str) -> None:
        if not self._auto_load_enabled or self._is_relay_active():
            return
        refresh_token = self.auth_sync_service.resolve_refresh_token_by_access_token(access_token)
        if refresh_token != self._last_model_refresh_token:
            self._last_model_refresh_token = refresh_token
            self._schedule_refresh_traffic()

    def _on_proxy_traffic_update(self, up_bytes: int, down_bytes: int) -> None:
        try:
            self._post_ui(lambda: self._update_traffic_status(up_bytes, down_bytes))
        except tk.TclError:
            pass

    def _update_traffic_status(self, up_bytes: int, down_bytes: int) -> None:
        self._traffic_status_var.set(
            f"上行: {self._format_traffic_bytes(up_bytes, 3)}  下行: {self._format_traffic_bytes(down_bytes, 3)}"
        )

    def _on_auto_load_toggled(self) -> None:
        if self._is_relay_active():
            return
        enabled = self.auto_load_var.get()
        with self._auto_load_lock:
            self._auto_load_enabled = enabled
        self._persist_config()
        if enabled:
            if self._round_robin_enabled():
                self._first_text_disabled_at = time.monotonic()
            self._recompute_auto_load_target()
            return
        self._last_model_refresh_token = ""
        self._set_auto_load_target("", "")
        self._clear_proxy_kill_pending()
        self.refresh_auth_files(update_status=False)

    def _on_quota_warmup_toggled(self) -> None:
        if self._is_relay_active():
            return
        self._configure_quota_warmup()
        self._persist_config()
        self._recompute_auto_load_target()

    def _configure_quota_warmup(self) -> None:
        enabled = self.quota_warmup_var.get() and not self._is_relay_active()
        self.quota_warmup_service.configure(
            enabled, self.quota_warmup_model_var.get().strip(),
            self.timezone_name_var.get().strip() if self.timezone_override_var.get() else None)
        if self._quota_warmup_model_entry is not None:
            self._quota_warmup_model_entry.configure(state=tk.NORMAL if enabled else tk.DISABLED)

    def _on_quota_warmup_model_edited(self, _event: tk.Event | None = None) -> str:
        model = self.quota_warmup_model_var.get().strip() or DEFAULT_WARMUP_MODEL
        self.quota_warmup_model_var.set(model)
        self._configure_quota_warmup()
        self._persist_config()
        return "break"

    def _is_relay_active(self) -> bool:
        return self._active_credential_type == CREDENTIAL_TYPE_RELAY_API

    def _refresh_credential_mode_state(self) -> None:
        state = tk.DISABLED if self._is_relay_active() else tk.NORMAL
        if self._auto_load_check is not None:
            self._auto_load_check.configure(state=state)
        if self._quota_warmup_check is not None:
            self._quota_warmup_check.configure(state=state)
            self._configure_quota_warmup()
        if hasattr(self, "_timezone_override_check"):
            self._timezone_override_check.configure(state=state)
        if hasattr(self, "_language_override_check"):
            self._language_override_check.configure(state=state)
        if self._is_relay_active():
            self._timezone_combo.configure(state=tk.DISABLED)
            self._language_combo.configure(state=tk.DISABLED)
        else:
            self._timezone_combo.configure(
                state=tk.NORMAL if self.timezone_override_var.get() else tk.DISABLED)
            self._language_combo.configure(
                state=tk.NORMAL if self.language_override_var.get() else tk.DISABLED)
        if self._is_relay_active():
            self._token_speed_var.set(_IDLE_TOKEN_SPEED_TEXT)
            self._last_model_refresh_token = ""
            self._set_auto_load_target("", "")
            self._clear_proxy_kill_pending()

    def _round_robin_enabled(self) -> bool:
        return getattr(self, "_round_robin", False) and self._auto_load_enabled and not self._is_relay_active()

    def _on_round_robin_toggled(self) -> None:
        self._round_robin = self.round_robin_var.get()
        with self._auto_load_lock:
            self._round_robin_recovery.clear()
        if self._round_robin_enabled():
            self._first_text_disabled_at = time.monotonic()
            self._clear_proxy_kill_pending()
        self._persist_config()
        self._recompute_auto_load_target()

    def _round_robin_rows(self, rows):
        return [row for row in rows if not row.disabled and row.access_token
                and self._is_auto_load_quota_usable(row.quota)
                and not self._auth_cooldown.upstream_remaining(self._auth_cooldown.key(row))]

    def _recompute_auto_load_target(self, *, targeted_timeout: bool = False, excluded_accounts=frozenset()) -> None:
        if self._is_relay_active():
            self._set_auto_load_target("", "")
            self._clear_proxy_kill_pending()
            return
        with self._auto_load_lock:
            if not self._auto_load_enabled:
                return
            current_refresh_token = self._auto_load_target_refresh_token
            current_access_token = self._auto_load_target_access_token
        rows = self.auth_sync_service.list_auth_rows()
        round_robin = self._round_robin_enabled()
        if round_robin:
            rows = self._round_robin_rows(rows)
        else:
            rows = [row for row in rows if not row.disabled and self._is_auto_load_quota_usable(row.quota)
                    and not self._auth_cooldown.remaining(self._auth_cooldown.key(row))]
        if excluded_accounts:
            rows = [row for row in rows if row.access_token and self._auth_cooldown.key(row) not in excluded_accounts]
            if not rows:
                return
        if not rows:
            self._set_auto_load_target("", "")
            self._clear_proxy_kill_pending()
            print("[AutoLoad] 当前没有可选授权文件", flush=True)
            self.refresh_auth_files(update_status=False)
            return
        using_warmup = False
        if not round_robin and self.quota_warmup_var.get():
            warmup_rows = [row for row in rows if self._is_quota_warmup_candidate(row.quota)]
            if warmup_rows:
                rows = warmup_rows
                using_warmup = True
        priority_rows = [
            row
            for row in rows
            if row.load_strategy == LoadStrategy.PRIORITY
        ]
        if priority_rows and not using_warmup and not round_robin:
            rows = priority_rows
        row = max(rows, key=lambda item: (self._quota_priority(item.quota), item.refresh_token))
        target_changed = row.refresh_token != current_refresh_token or row.access_token != current_access_token
        self._set_auto_load_target(row.refresh_token, row.access_token, row.account_id)
        if target_changed:
            print(
                f"[AutoLoad] 负载目标: account_id={row.account_id} quota={row.quota}",
                flush=True,
            )
        if not targeted_timeout and not round_robin:
            self._sync_proxy_kill_pending_with_target(row.access_token)
        self.refresh_auth_files(update_status=False)

    def _set_auto_load_target(self, refresh_token: str, access_token: str, account_id: str = "") -> None:
        with self._auto_load_lock:
            target_changed = (
                refresh_token != self._auto_load_target_refresh_token
                or access_token != self._auto_load_target_access_token
                or account_id != self._auto_load_target_account_id
            )
            self._auto_load_target_refresh_token = refresh_token
            self._auto_load_target_access_token = access_token
            self._auto_load_target_account_id = account_id
            if target_changed:
                self._auto_load_target_selected_at = time.monotonic()
                if self._proxy_kill_pending_reason == ProxyKillReason.QUOTA_DROP:
                    self._clear_proxy_kill_pending_locked()

    def _restart_proxy_server_async(self) -> bool:
        with self._proxy_restart_lock:
            if self._proxy_restart_pending:
                return False
            if not (self.service.process and self.service.process.poll() is None):
                return False
            self._proxy_restart_pending = True
        Thread(target=self._restart_proxy_server_worker, daemon=True).start()
        return True

    def _restart_proxy_server_worker(self) -> None:
        try:
            self._post_ui(lambda: self._service_status_var.set("正在应用二级代理配置…"))
        except tk.TclError:
            pass
        try:
            self.service.stop()
            time.sleep(0.3)
            ok, message = self.service.run()
            if not ok:
                print(f"[ProxyWindow] 代理重启失败: {message}", flush=True)
                try:
                    self._post_ui(lambda text=message: self._service_status_var.set(f"代理重启失败：{text}"))
                except tk.TclError:
                    pass
            else:
                try:
                    self._post_ui(
                        lambda: self._service_status_var.set(f"代理运行中：127.0.0.1:{self.service.config.port}")
                    )
                except tk.TclError:
                    pass
        except Exception as exc:
            print(f"[ProxyWindow] 代理重启异常: {exc}", flush=True)
            try:
                self._post_ui(lambda text=str(exc): self._service_status_var.set(f"代理重启失败：{text}"))
            except tk.TclError:
                pass
        finally:
            with self._proxy_restart_lock:
                self._proxy_restart_pending = False
            try:
                self._post_ui(self._update_toggle_button)
            except tk.TclError:
                pass

    def _update_proxy_kill_pending_for_used_token(self, used_access_token: str) -> None:
        used_access_token = used_access_token.strip()
        if not used_access_token:
            return
        mismatch_detected = False
        mismatch_resolved = False
        with self._auto_load_lock:
            self._last_used_access_token = used_access_token
            if not self._auto_load_enabled:
                self._clear_proxy_kill_pending_locked()
                return
            target_access_token = self._auto_load_target_access_token.strip()
            if not target_access_token:
                self._clear_proxy_kill_pending_locked()
                return
            if used_access_token == target_access_token:
                if self._proxy_kill_pending_reason != ProxyKillReason.QUOTA_DROP:
                    mismatch_resolved = self._proxy_kill_pending
                    self._clear_proxy_kill_pending_locked()
            else:
                state_changed = (
                    not self._proxy_kill_pending
                    or self._proxy_kill_pending_access_token != target_access_token
                    or self._proxy_kill_pending_used_access_token != used_access_token
                )
                self._proxy_kill_pending = True
                self._proxy_kill_pending_reason = ProxyKillReason.TOKEN_MISMATCH
                self._proxy_kill_pending_access_token = target_access_token
                self._proxy_kill_pending_used_access_token = used_access_token
                if state_changed:
                    self._proxy_kill_attempt_in_flight = False
                    mismatch_detected = True
        if mismatch_resolved:
            print("[AutoLoad] 实际消耗 token 已与当前选举目标一致，停止等待断连", flush=True)
            return
        if mismatch_detected:
            print(
                "[AutoLoad] 检测到 token 消耗未命中当前选举目标，等待下一次 WebSocket ping/pong 断开旧连接",
                flush=True,
            )

    def _sync_proxy_kill_pending_with_target(self, target_access_token: str) -> None:
        with self._auto_load_lock:
            if not self._auto_load_enabled or not target_access_token:
                self._clear_proxy_kill_pending_locked()
                return
            if (
                self._proxy_kill_pending_reason != ProxyKillReason.QUOTA_DROP
                and self._last_used_access_token
                and self._last_used_access_token == target_access_token
            ):
                self._clear_proxy_kill_pending_locked()

    def _clear_proxy_kill_pending(self) -> None:
        with self._auto_load_lock:
            self._clear_proxy_kill_pending_locked()

    def _consume_proxy_kill_pending(self) -> str:
        with self._auto_load_lock:
            if (not self._is_proxy_kill_pending_locked() or self._proxy_kill_attempt_in_flight
                    or not self._auto_load_enabled or self._is_relay_active()):
                return ""
            now = time.monotonic()
            if now < self._proxy_kill_next_allowed_at:
                return ""
            old_token = self._proxy_kill_pending_used_access_token
            if self._proxy_kill_pending_reason == ProxyKillReason.QUOTA_DROP:
                old_token = next((row.access_token for row in tuple(self._auth_rows_by_item.values())
                                  if isinstance(row, AuthFileRow) and row.refresh_token == old_token), "")
            target = self._auto_load_target_access_token
            if not old_token or not target or old_token == target:
                self._clear_proxy_kill_pending_locked()
                return ""
            self._proxy_kill_attempt_in_flight = True
            self._proxy_kill_next_allowed_at = now + _AUTO_LOAD_MISMATCH_WINDOW_SECONDS
            reason = self._proxy_kill_pending_reason
        scope = sha256(old_token.encode()).hexdigest()
        print(f"[AutoLoad] WebSocket ping/pong 检查旧连接: reason={reason} account={scope[:12]}", flush=True)
        return scope

    def _record_proxy_kill_result(self, killed: int) -> None:
        with self._auto_load_lock:
            self._proxy_kill_attempt_in_flight = False
            if killed > 0:
                self._clear_proxy_kill_pending_locked(preserve_cooldown=True)
                return
            if self._proxy_kill_pending:
                print("[AutoLoad] 本次未找到可断开的旧连接，保留断连等待并按冷却时间重试", flush=True)

    def _request_manual_proxy_kill(self) -> None:
        with self._auto_load_lock:
            self._manual_proxy_kill_pending = True
        print("[ProxyWindow] 已请求断开代理长连接", flush=True)

    def _consume_manual_proxy_kill_pending(self) -> bool:
        with self._auto_load_lock:
            if not self._manual_proxy_kill_pending:
                return False
            self._manual_proxy_kill_pending = False
        return True

    def _record_manual_proxy_kill_result(self, killed: int, tracked: int, reset: int) -> None:
        print(f"[ProxyWindow] 已断开代理连接: tracked={tracked} reset={reset} killed={killed}", flush=True)

    def _is_proxy_kill_pending_locked(self) -> bool:
        return self._proxy_kill_pending

    def _clear_proxy_kill_pending_locked(self, preserve_cooldown: bool = False) -> None:
        next_allowed_at = self._proxy_kill_next_allowed_at if preserve_cooldown else 0.0
        self._proxy_kill_pending = False
        self._proxy_kill_pending_access_token = ""
        self._proxy_kill_pending_used_access_token = ""
        self._proxy_kill_pending_reason = ProxyKillReason.NONE
        self._proxy_kill_next_allowed_at = next_allowed_at
        self._proxy_kill_attempt_in_flight = False

    def _on_auto_reset_credit_toggled(self) -> None:
        self.auth_reset_credit_service.set_auto_use_enabled(self.auto_reset_credit_var.get())
        self._persist_config()

    def _on_auto_retry_toggled(self) -> None:
        self.codex_retry_service.set_enabled(self.auto_retry_var.get())
        self.quota_recovery_service.set_enabled(self.auto_retry_var.get())
        self._persist_config()

    def _log_quota_recovery(self, message: str, thread_id: str) -> None:
        print(f"[QuotaRecovery] {message} thread={thread_id}", flush=True)
        if message.startswith(("自动恢复已停止", "自动恢复成功")):
            self._post_ui(lambda: self._service_status_var.set(message))

    def _continue_after_quota_error(self, thread_id: str, *, after_no_candidates=False) -> None:
        self.quota_recovery_service.continue_after_quota_error(
            thread_id, self._app_server_mqtt.request, self.root.after, self._post_ui,
            lambda: not self._closing, after_no_candidates=after_no_candidates,
        )

    def _observe_quota_recovery_protocol(self, message, direction):
        if self.quota_recovery_service.accepts_protocol_event(message):
            self._post_ui(lambda: self.quota_recovery_service.observe(
                message, direction, request=self._app_server_mqtt.request, schedule=self.root.after,
                post=self._post_ui, is_open=lambda: not self._closing,
            ))

    def _persist_config(self) -> None:
        try:
            port = int(self.port_var.get().strip())
        except ValueError:
            return
        upstream_proxy = self.upstream_proxy_var.get().strip()
        if self.use_upstream_proxy_var.get() and not upstream_proxy:
            return
        self.config_service.save(
            AppConfig(
                timezone_override=self.timezone_override_var.get(),
                timezone_name=self.timezone_name_var.get().strip() or DEFAULT_TIMEZONE,
                language_override=self.language_override_var.get(),
                language_name=self.language_name_var.get().strip() or DEFAULT_LANGUAGE,
                port=port,
                upstream_proxy=upstream_proxy,
                use_upstream_proxy=self.use_upstream_proxy_var.get(),
                auto_load=self.auto_load_var.get(),
                auto_retry=self.auto_retry_var.get(),
                auto_start_codex=self.auto_start_codex_var.get(),
                first_text_timeout=self.first_text_timeout_var.get(),
                round_robin=self.round_robin_var.get(),
                quota_warmup=self.quota_warmup_var.get(),
                quota_warmup_model=self.quota_warmup_model_var.get().strip() or DEFAULT_WARMUP_MODEL,
                auto_reset_credit=self.auto_reset_credit_var.get(),
                active_credential_type=self._active_credential_type,
                active_credential_id=self._active_credential_id,
                relay_previous_model_provider_line=self._relay_previous_model_provider_line,
                cloud_s3_address=self.cloud_s3_address_var.get().strip(),
                cloud_bucket_name=self.cloud_bucket_name_var.get().strip(),
                cloud_account=self.cloud_account_var.get().strip(),
                cloud_password=self.cloud_password_var.get(),
            )
        )

    def open_cloud_storage_window(self) -> None:
        if self._cloud_storage_window is not None and self._cloud_storage_window.winfo_exists():
            self._cloud_storage_window.lift()
            self._cloud_storage_window.focus_force()
            return

        dialog = tk.Toplevel(self.root)
        self._cloud_storage_window = dialog
        dialog.title("云同步")
        dialog.transient(self.root)
        dialog.resizable(True, True)
        dialog.protocol("WM_DELETE_WINDOW", self._close_cloud_storage_window)
        self._bind_dialog_close_keys(dialog)
        dialog.bind("<Destroy>", lambda event: self._on_cloud_storage_window_destroy(event, dialog), add="+")
        self._center_child_window(dialog, 720, 460)

        s3_address_var = tk.StringVar(value=self.cloud_s3_address_var.get())
        bucket_name_var = tk.StringVar(value=self.cloud_bucket_name_var.get())
        account_var = tk.StringVar(value=self.cloud_account_var.get())
        password_var = tk.StringVar(value=self.cloud_password_var.get())

        def persist_cloud_storage(*_args: object) -> None:
            if not self._cloud_sync_config_trace_enabled:
                return
            self.cloud_s3_address_var.set(s3_address_var.get().strip())
            self.cloud_bucket_name_var.set(bucket_name_var.get().strip())
            self.cloud_account_var.set(account_var.get().strip())
            self.cloud_password_var.set(password_var.get())
            self._persist_config()

        s3_address_var.trace_add("write", persist_cloud_storage)
        bucket_name_var.trace_add("write", persist_cloud_storage)
        account_var.trace_add("write", persist_cloud_storage)
        password_var.trace_add("write", persist_cloud_storage)
        self._cloud_sync_config_vars = (s3_address_var, bucket_name_var, account_var, password_var)

        body = ttk.Frame(dialog, padding=14)
        body.pack(fill="both", expand=True)
        body.rowconfigure(1, weight=1)
        body.columnconfigure(0, weight=1)

        config_frame = ttk.LabelFrame(body, text="连接配置", padding=10)
        config_frame.grid(row=0, column=0, sticky="ew")
        config_frame.columnconfigure(1, weight=1)
        config_frame.columnconfigure(3, weight=1)

        ttk.Label(config_frame, text="(s3)地址：").grid(row=0, column=0, sticky="e", pady=(0, 8), padx=(0, 8))
        s3_entry = ttk.Entry(config_frame, textvariable=s3_address_var, width=36)
        s3_entry.grid(row=0, column=1, columnspan=3, sticky="ew", pady=(0, 8))
        ttk.Label(config_frame, text="桶名：").grid(row=1, column=0, sticky="e", pady=(0, 8), padx=(0, 8))
        ttk.Entry(config_frame, textvariable=bucket_name_var, width=24).grid(row=1, column=1, sticky="ew", pady=(0, 8), padx=(0, 12))
        ttk.Label(config_frame, text="账号：").grid(row=1, column=2, sticky="e", pady=(0, 8), padx=(0, 8))
        ttk.Entry(config_frame, textvariable=account_var, width=24).grid(row=1, column=3, sticky="ew", pady=(0, 8))
        ttk.Label(config_frame, text="密码：").grid(row=2, column=0, sticky="e", padx=(0, 8))
        ttk.Entry(config_frame, textvariable=password_var, width=24, show="*").grid(row=2, column=1, sticky="ew", padx=(0, 12))

        list_frame = ttk.LabelFrame(body, text="云端版本", padding=10)
        list_frame.grid(row=1, column=0, sticky="nsew", pady=(10, 0))
        list_frame.rowconfigure(0, weight=1)
        list_frame.columnconfigure(0, weight=1)

        columns = ("name", "object_count", "size", "last_modified")
        self._cloud_sync_tree = ttk.Treeview(list_frame, columns=columns, show="headings", selectmode="browse")
        self._cloud_sync_tree.heading("name", text="版本")
        self._cloud_sync_tree.heading("object_count", text="文件数")
        self._cloud_sync_tree.heading("size", text="大小")
        self._cloud_sync_tree.heading("last_modified", text="最后修改")
        self._cloud_sync_tree.column("name", width=260, anchor="w", stretch=True)
        self._cloud_sync_tree.column("object_count", width=80, anchor="center", stretch=False)
        self._cloud_sync_tree.column("size", width=90, anchor="center", stretch=False)
        self._cloud_sync_tree.column("last_modified", width=150, anchor="center", stretch=False)
        self._cloud_sync_tree.bind("<Double-1>", self._on_cloud_sync_tree_double_click)
        self._cloud_sync_tree.grid(row=0, column=0, sticky="nsew")
        y_scroll = ttk.Scrollbar(list_frame, orient="vertical", command=self._cloud_sync_tree.yview)
        self._cloud_sync_tree.configure(yscrollcommand=y_scroll.set)
        y_scroll.grid(row=0, column=1, sticky="ns")

        button_row = ttk.Frame(body)
        button_row.grid(row=2, column=0, sticky="ew", pady=(10, 0))
        button_row.columnconfigure(0, weight=1)

        self._cloud_sync_refresh_button = ttk.Button(
            button_row,
            text="刷新",
            command=lambda: self._run_cloud_sync_action(CloudSyncAction.REFRESH),
        )
        self._cloud_sync_refresh_button.pack(side="right")
        self._cloud_sync_upload_button = ttk.Button(
            button_row,
            text="同步",
            command=lambda: self._run_cloud_sync_action(CloudSyncAction.UPLOAD),
        )
        self._cloud_sync_upload_button.pack(side="right", padx=(0, 8))
        self._cloud_sync_pull_button = ttk.Button(
            button_row,
            text="拉取",
            command=lambda: self._run_cloud_sync_action(CloudSyncAction.PULL),
        )
        self._cloud_sync_pull_button.pack(side="right", padx=(0, 8))
        self._cloud_sync_delete_button = ttk.Button(
            button_row,
            text="删除",
            command=lambda: self._run_cloud_sync_action(CloudSyncAction.DELETE),
        )
        self._cloud_sync_delete_button.pack(side="right", padx=(0, 8))
        s3_entry.focus_set()

    def _close_cloud_storage_window(self) -> None:
        if self._cloud_storage_window is None:
            return
        try:
            self._cloud_storage_window.destroy()
        except tk.TclError:
            pass
        self._cloud_storage_window = None

    def _on_cloud_storage_window_destroy(self, event: tk.Event, dialog: tk.Toplevel) -> None:
        if event.widget is dialog:
            self._cloud_storage_window = None
            self._cloud_sync_tree = None
            self._cloud_sync_refresh_button = None
            self._cloud_sync_upload_button = None
            self._cloud_sync_pull_button = None
            self._cloud_sync_delete_button = None
            self._cloud_sync_versions_by_item.clear()
            self._cloud_sync_config_vars = None

    def _run_cloud_sync_action(self, action: str) -> None:
        if self._cloud_sync_running:
            return
        service = self._create_cloud_sync_service()
        if service is None:
            return

        selected_version = self._get_selected_cloud_sync_version()
        if action in {CloudSyncAction.PULL, CloudSyncAction.DELETE} and selected_version is None:
            messagebox.showwarning("云同步", "请先选择一个云端版本。", parent=self._cloud_storage_window)
            return
        if action == CloudSyncAction.DELETE and selected_version is not None:
            if not messagebox.askyesno("云同步", f"确认删除云端版本 {selected_version.name} 吗？", parent=self._cloud_storage_window):
                return
        if action == CloudSyncAction.PULL and selected_version is not None:
            message = f"确认拉取云端版本 {selected_version.name} 并替换本地对应数据吗？"
            if not messagebox.askyesno("云同步", message, parent=self._cloud_storage_window):
                return

        self._cloud_sync_running = True
        self._set_cloud_sync_buttons_state()
        Thread(target=self._cloud_sync_worker, args=(service, action, selected_version), daemon=True).start()

    def _create_cloud_sync_service(self) -> CloudSyncService | None:
        config = self._cloud_sync_config()
        if not config.s3_address or not config.bucket_name or not config.account or not config.password:
            messagebox.showwarning("云同步", "请先填写云同步配置。", parent=self._cloud_storage_window)
            return None
        return CloudSyncService(config, root_dir=data_root())

    def _cloud_sync_config(self) -> CloudSyncConfig:
        return CloudSyncConfig(
            s3_address=self.cloud_s3_address_var.get().strip(),
            bucket_name=self.cloud_bucket_name_var.get().strip(),
            account=self.cloud_account_var.get().strip(),
            password=self.cloud_password_var.get(),
        )

    def _get_selected_cloud_sync_version(self) -> CloudSyncVersion | None:
        if self._cloud_sync_tree is None:
            return None
        selection = self._cloud_sync_tree.selection()
        if not selection:
            return None
        return self._cloud_sync_versions_by_item.get(selection[0])

    def _on_cloud_sync_tree_double_click(self, event: tk.Event) -> None:
        if self._cloud_sync_tree is None:
            return
        row_id = self._cloud_sync_tree.identify_row(event.y)
        if not row_id:
            return
        version = self._cloud_sync_versions_by_item.get(row_id)
        if version is None:
            return
        self.open_cloud_file_window(version)

    def open_cloud_file_window(self, version: CloudSyncVersion) -> None:
        dialog = tk.Toplevel(self.root)
        dialog.title(f"云同步文件 - {version.name}")
        dialog.transient(self.root)
        dialog.resizable(True, True)
        dialog.protocol("WM_DELETE_WINDOW", dialog.destroy)
        self._bind_dialog_close_keys(dialog)
        self._center_child_window(dialog, 760, 460)

        body = ttk.Frame(dialog, padding=12)
        body.pack(fill="both", expand=True)
        body.rowconfigure(0, weight=1)
        body.columnconfigure(0, weight=1)

        tree_frame = ttk.Frame(body)
        tree_frame.grid(row=0, column=0, sticky="nsew")
        tree_frame.rowconfigure(0, weight=1)
        tree_frame.columnconfigure(0, weight=1)

        columns = ("size", "last_modified", "key")
        tree = ttk.Treeview(tree_frame, columns=columns, selectmode="browse")
        tree.heading("#0", text="文件")
        tree.heading("size", text="大小")
        tree.heading("last_modified", text="最后修改")
        tree.heading("key", text="云端路径")
        tree.column("#0", width=340, anchor="w", stretch=True)
        tree.column("size", width=90, anchor="center", stretch=False)
        tree.column("last_modified", width=150, anchor="center", stretch=False)
        tree.column("key", width=320, anchor="w", stretch=True)
        tree.grid(row=0, column=0, sticky="nsew")
        y_scroll = ttk.Scrollbar(tree_frame, orient="vertical", command=tree.yview)
        tree.configure(yscrollcommand=y_scroll.set)
        y_scroll.grid(row=0, column=1, sticky="ns")

        button_row = ttk.Frame(body)
        button_row.grid(row=1, column=0, sticky="ew", pady=(10, 0))
        button_row.columnconfigure(0, weight=1)
        key_by_item: dict[str, str] = {}
        prefix_by_item: dict[str, str] = {}
        running = False
        delete_button: ttk.Button | None = None
        refresh_button: ttk.Button | None = None

        def set_buttons_state() -> None:
            state = tk.DISABLED if running else tk.NORMAL
            for button in (delete_button, refresh_button):
                if button is not None:
                    button.config(state=state)

        def render_files(files: list[CloudSyncFile]) -> None:
            if not dialog.winfo_exists():
                return
            for item_id in tree.get_children():
                tree.delete(item_id)
            key_by_item.clear()
            prefix_by_item.clear()
            folder_items: dict[str, str] = {"": ""}
            for file_item in files:
                parts = [part for part in file_item.relative_path.split("/") if part]
                if not parts:
                    continue
                parent_key = ""
                parent_item = ""
                for folder in parts[:-1]:
                    folder_key = f"{parent_key}{folder}/"
                    folder_item = folder_items.get(folder_key)
                    if folder_item is None:
                        folder_item = tree.insert(parent_item, "end", text=folder, values=("", "", ""))
                        folder_items[folder_key] = folder_item
                        prefix_by_item[folder_item] = f"{version.prefix}{folder_key}"
                    parent_key = folder_key
                    parent_item = folder_item
                item_id = tree.insert(
                    parent_item,
                    "end",
                    text=parts[-1],
                    values=(self._format_traffic_bytes(file_item.size), file_item.last_modified, file_item.key),
                )
                key_by_item[item_id] = file_item.key
            for item_id in tree.get_children():
                tree.item(item_id, open=True)

        def finish_refresh(files: list[CloudSyncFile], error: str) -> None:
            nonlocal running
            running = False
            set_buttons_state()
            if not dialog.winfo_exists():
                return
            if error:
                messagebox.showerror("云同步失败", error, parent=dialog)
                return
            render_files(files)

        def refresh_files() -> None:
            nonlocal running
            if running:
                return
            service = self._create_cloud_sync_service()
            if service is None:
                return
            running = True
            set_buttons_state()

            def worker() -> None:
                files: list[CloudSyncFile] = []
                error = ""
                try:
                    files = service.list_version_files(version.prefix)
                except Exception as exc:
                    error = str(exc)
                self._post_ui(lambda: finish_refresh(files, error))

            Thread(target=worker, daemon=True).start()

        def finish_preview(error: str) -> None:
            nonlocal running
            running = False
            set_buttons_state()
            if dialog.winfo_exists() and error:
                messagebox.showerror("云同步失败", error, parent=dialog)

        def preview_file(key: str) -> None:
            nonlocal running
            if running:
                return
            service = self._create_cloud_sync_service()
            if service is None:
                return
            running = True
            set_buttons_state()

            def worker() -> None:
                error = ""
                try:
                    suffix = Path(key).suffix or ".txt"
                    preview_dir = Path(tempfile.gettempdir()) / "codex_cloud_sync_preview"
                    preview_dir.mkdir(parents=True, exist_ok=True)
                    preview_path = preview_dir / Path(key).name
                    if preview_path.exists():
                        preview_path = preview_dir / f"{Path(key).stem}_{int(time.time())}{suffix}"
                    service.download_file_to(key, preview_path)
                    subprocess.Popen(["open" if sys.platform == "darwin" else "notepad.exe", str(preview_path)])
                except Exception as exc:
                    error = str(exc)
                self._post_ui(lambda: finish_preview(error))

            Thread(target=worker, daemon=True).start()

        def on_tree_double_click(event: tk.Event) -> None:
            row_id = tree.identify_row(event.y)
            if not row_id:
                return
            key = key_by_item.get(row_id)
            if key:
                preview_file(key)

        def on_tree_motion(event: tk.Event) -> None:
            row_id = tree.identify_row(event.y)
            if not row_id:
                tree.configure(cursor="")
                self._hide_tooltip()
                return
            key = key_by_item.get(row_id) or prefix_by_item.get(row_id)
            if not key:
                tree.configure(cursor="")
                self._hide_tooltip()
                return
            tree.configure(cursor="hand2" if row_id in key_by_item else "")
            self._show_tooltip(event.x_root, event.y_root, key)

        def finish_delete(files: list[CloudSyncFile], versions: list[CloudSyncVersion], error: str) -> None:
            nonlocal running
            running = False
            set_buttons_state()
            if not dialog.winfo_exists():
                return
            if error:
                messagebox.showerror("云同步失败", error, parent=dialog)
                return
            render_files(files)
            self._render_cloud_sync_versions(versions)

        def delete_selected() -> None:
            nonlocal running
            if running:
                return
            selection = tree.selection()
            if not selection:
                messagebox.showwarning("云同步", "请先选择要删除的云端文件。", parent=dialog)
                return
            item_id = selection[0]
            key = key_by_item.get(item_id)
            prefix = prefix_by_item.get(item_id)
            name = tree.item(item_id, "text")
            if not key and not prefix:
                return
            message = f"确认删除云端文件 {name} 吗？" if key else f"确认删除云端目录 {name} 及其所有文件吗？"
            if not messagebox.askyesno("云同步", message, parent=dialog):
                return
            service = self._create_cloud_sync_service()
            if service is None:
                return
            running = True
            set_buttons_state()

            def worker() -> None:
                files: list[CloudSyncFile] = []
                versions: list[CloudSyncVersion] = []
                error = ""
                try:
                    if key:
                        service.delete_file(key)
                    elif prefix:
                        service.delete_prefix(prefix)
                    versions, files = service.list_versions_with_files(version.prefix)
                except Exception as exc:
                    error = str(exc)
                self._post_ui(lambda: finish_delete(files, versions, error))

            Thread(target=worker, daemon=True).start()

        tree.bind("<Double-1>", on_tree_double_click)
        tree.bind("<Motion>", on_tree_motion)
        tree.bind("<Leave>", lambda _event: self._hide_tooltip())
        delete_button = ttk.Button(button_row, text="删除", command=delete_selected)
        delete_button.pack(side="right")
        refresh_button = ttk.Button(button_row, text="刷新", command=refresh_files)
        refresh_button.pack(side="right", padx=(0, 8))
        refresh_files()

    def _close_cloud_file_window(self) -> None:
        if self._cloud_file_window is None:
            return
        try:
            self._cloud_file_window.destroy()
        except tk.TclError:
            pass
        self._cloud_file_window = None

    def _on_cloud_file_window_destroy(self, event: tk.Event, dialog: tk.Toplevel) -> None:
        if event.widget is dialog:
            self._cloud_file_window = None
            self._cloud_file_tree = None
            self._cloud_file_delete_button = None
            self._cloud_file_refresh_button = None
            self._cloud_file_version = None
            self._cloud_file_key_by_item.clear()
            self._cloud_file_prefix_by_item.clear()
            self._cloud_file_running = False

    def _cloud_sync_worker(
        self,
        service: CloudSyncService,
        action: str,
        selected_version: CloudSyncVersion | None,
    ) -> None:
        versions: list[CloudSyncVersion] = []
        message = ""
        error = ""
        try:
            if action == CloudSyncAction.REFRESH:
                versions = service.list_versions()
            elif action == CloudSyncAction.UPLOAD:
                versions = service.sync_auth_and_list_versions()
            elif action == CloudSyncAction.PULL:
                assert selected_version is not None
                def apply_version(version_root: Path) -> None:
                    nonlocal message
                    message = self.auth_sync_service.apply_cloud_version(version_root, service._apply_pulled_version)
                service.pull_version(selected_version.prefix, apply_version=apply_version)
            elif action == CloudSyncAction.DELETE:
                assert selected_version is not None
                service.delete_version(selected_version.prefix)
                versions = service.list_versions()
        except Exception as exc:
            error = str(exc)
        self._post_ui(lambda: self._finish_cloud_sync_action(versions, message, error, action))

    def _finish_cloud_sync_action(
        self,
        versions: list[CloudSyncVersion],
        message: str,
        error: str,
        action: str,
    ) -> None:
        self._cloud_sync_running = False
        self._set_cloud_sync_buttons_state()
        if error:
            messagebox.showerror("云同步失败", error, parent=self._cloud_storage_window)
            return
        if action != CloudSyncAction.PULL:
            self._render_cloud_sync_versions(versions)
        if action == CloudSyncAction.PULL:
            previous_cloud_config = self._cloud_sync_config()
            self._reload_config_from_disk()
            if self._cloud_sync_config() != previous_cloud_config:
                self._render_cloud_sync_versions([])
            self.auth_sync_service.invalidate_cached_state()
            self.refresh_auth_files(update_status=False)
            self.auth_usage_service.request_refresh()
            self._recompute_auto_load_target()
            messagebox.showinfo("云同步", "拉取完成，已替换本地对应数据。" + ("\n" + message if message else ""), parent=self._cloud_storage_window)
        elif action == CloudSyncAction.UPLOAD:
            messagebox.showinfo("云同步", "同步完成。", parent=self._cloud_storage_window)

    def _render_cloud_sync_versions(self, versions: list[CloudSyncVersion]) -> None:
        if self._cloud_sync_tree is None:
            return
        for item_id in self._cloud_sync_tree.get_children():
            self._cloud_sync_tree.delete(item_id)
        self._cloud_sync_versions_by_item.clear()
        for version in versions:
            item_id = self._cloud_sync_tree.insert(
                "",
                "end",
                values=(
                    version.name,
                    version.object_count,
                    self._format_traffic_bytes(version.size),
                    version.last_modified,
                ),
            )
            self._cloud_sync_versions_by_item[item_id] = version

    def _set_cloud_sync_buttons_state(self) -> None:
        buttons = (
            self._cloud_sync_refresh_button,
            self._cloud_sync_upload_button,
            self._cloud_sync_pull_button,
            self._cloud_sync_delete_button,
        )
        state = tk.DISABLED if self._cloud_sync_running else tk.NORMAL
        for button in buttons:
            if button is not None:
                button.config(state=state)

    def _refresh_cloud_file_tree(self) -> None:
        if self._cloud_file_running:
            return
        service = self._create_cloud_sync_service()
        if service is None or self._cloud_file_version is None:
            return
        self._cloud_file_running = True
        self._set_cloud_file_buttons_state()
        Thread(target=self._cloud_file_refresh_worker, args=(service, self._cloud_file_version), daemon=True).start()

    def _cloud_file_refresh_worker(self, service: CloudSyncService, version: CloudSyncVersion) -> None:
        files: list[CloudSyncFile] = []
        error = ""
        try:
            files = service.list_version_files(version.prefix)
        except Exception as exc:
            error = str(exc)
        self._post_ui(lambda: self._finish_cloud_file_refresh(files, error))

    def _finish_cloud_file_refresh(self, files: list[CloudSyncFile], error: str) -> None:
        self._cloud_file_running = False
        self._set_cloud_file_buttons_state()
        if error:
            messagebox.showerror("云同步失败", error, parent=self._cloud_file_window)
            return
        self._render_cloud_files(files)

    def _render_cloud_files(self, files: list[CloudSyncFile]) -> None:
        if self._cloud_file_tree is None or self._cloud_file_version is None:
            return
        for item_id in self._cloud_file_tree.get_children():
            self._cloud_file_tree.delete(item_id)
        self._cloud_file_key_by_item.clear()
        self._cloud_file_prefix_by_item.clear()

        folder_items: dict[str, str] = {"": ""}
        for file_item in files:
            parts = [part for part in file_item.relative_path.split("/") if part]
            if not parts:
                continue
            parent_key = ""
            parent_item = ""
            for folder in parts[:-1]:
                folder_key = f"{parent_key}{folder}/"
                folder_item = folder_items.get(folder_key)
                if folder_item is None:
                    folder_item = self._cloud_file_tree.insert(parent_item, "end", text=folder, values=("", "", ""))
                    folder_items[folder_key] = folder_item
                    self._cloud_file_prefix_by_item[folder_item] = f"{self._cloud_file_version.prefix}{folder_key}"
                parent_key = folder_key
                parent_item = folder_item

            item_id = self._cloud_file_tree.insert(
                parent_item,
                "end",
                text=parts[-1],
                values=(
                    self._format_traffic_bytes(file_item.size),
                    file_item.last_modified,
                    file_item.key,
                ),
            )
            self._cloud_file_key_by_item[item_id] = file_item.key
        for item_id in self._cloud_file_tree.get_children():
            self._cloud_file_tree.item(item_id, open=True)

    def _on_cloud_file_tree_double_click(self, event: tk.Event) -> None:
        if self._cloud_file_tree is None:
            return
        row_id = self._cloud_file_tree.identify_row(event.y)
        if not row_id:
            return
        key = self._cloud_file_key_by_item.get(row_id)
        if not key:
            return
        self._preview_cloud_file(key)

    def _preview_cloud_file(self, key: str) -> None:
        if self._cloud_file_running:
            return
        service = self._create_cloud_sync_service()
        if service is None:
            return
        self._cloud_file_running = True
        self._set_cloud_file_buttons_state()
        Thread(target=self._cloud_file_preview_worker, args=(service, key), daemon=True).start()

    def _cloud_file_preview_worker(self, service: CloudSyncService, key: str) -> None:
        error = ""
        try:
            suffix = Path(key).suffix or ".txt"
            preview_dir = Path(tempfile.gettempdir()) / "codex_cloud_sync_preview"
            preview_dir.mkdir(parents=True, exist_ok=True)
            preview_path = preview_dir / Path(key).name
            if preview_path.exists():
                preview_path = preview_dir / f"{Path(key).stem}_{int(time.time())}{suffix}"
            service.download_file_to(key, preview_path)
            subprocess.Popen(["open" if sys.platform == "darwin" else "notepad.exe", str(preview_path)])
        except Exception as exc:
            error = str(exc)
        self._post_ui(lambda: self._finish_cloud_file_preview(error))

    def _finish_cloud_file_preview(self, error: str) -> None:
        self._cloud_file_running = False
        self._set_cloud_file_buttons_state()
        if error:
            messagebox.showerror("云同步失败", error, parent=self._cloud_file_window)

    def _delete_selected_cloud_file(self) -> None:
        if self._cloud_file_tree is None or self._cloud_file_running:
            return
        selection = self._cloud_file_tree.selection()
        if not selection:
            messagebox.showwarning("云同步", "请先选择要删除的云端文件。", parent=self._cloud_file_window)
            return
        item_id = selection[0]
        key = self._cloud_file_key_by_item.get(item_id)
        prefix = self._cloud_file_prefix_by_item.get(item_id)
        name = self._cloud_file_tree.item(item_id, "text")
        if not key and not prefix:
            return
        message = f"确认删除云端文件 {name} 吗？" if key else f"确认删除云端目录 {name} 及其所有文件吗？"
        if not messagebox.askyesno("云同步", message, parent=self._cloud_file_window):
            return
        service = self._create_cloud_sync_service()
        if service is None:
            return
        self._cloud_file_running = True
        self._set_cloud_file_buttons_state()
        Thread(target=self._cloud_file_delete_worker, args=(service, key, prefix), daemon=True).start()

    def _cloud_file_delete_worker(self, service: CloudSyncService, key: str | None, prefix: str | None) -> None:
        versions: list[CloudSyncVersion] = []
        files: list[CloudSyncFile] = []
        error = ""
        try:
            if key:
                service.delete_file(key)
            elif prefix:
                service.delete_prefix(prefix)
            if self._cloud_file_version is not None:
                versions, files = service.list_versions_with_files(self._cloud_file_version.prefix)
            else:
                versions = service.list_versions()
        except Exception as exc:
            error = str(exc)
        self._post_ui(lambda: self._finish_cloud_file_delete(files, versions, error))

    def _finish_cloud_file_delete(
        self,
        files: list[CloudSyncFile],
        versions: list[CloudSyncVersion],
        error: str,
    ) -> None:
        self._cloud_file_running = False
        self._set_cloud_file_buttons_state()
        if error:
            messagebox.showerror("云同步失败", error, parent=self._cloud_file_window)
            return
        self._render_cloud_files(files)
        self._render_cloud_sync_versions(versions)

    def _set_cloud_file_buttons_state(self) -> None:
        state = tk.DISABLED if self._cloud_file_running else tk.NORMAL
        for button in (self._cloud_file_delete_button, self._cloud_file_refresh_button):
            if button is not None:
                button.config(state=state)

    def _get_proxy_for_usage_request(self) -> str:
        with self._proxy_lock:
            if not self._use_upstream_proxy:
                return ""
            return self._upstream_proxy

    def _sync_proxy_config_cache(self) -> None:
        with self._proxy_lock:
            self._use_upstream_proxy = self.use_upstream_proxy_var.get()
            self._upstream_proxy = self.upstream_proxy_var.get().strip()

    def _reload_config_from_disk(self) -> None:
        loaded_config = self.config_service.load()
        if loaded_config is None:
            return
        self.port_var.set(str(loaded_config.port))
        self.upstream_proxy_var.set(loaded_config.upstream_proxy)
        self.use_upstream_proxy_var.set(loaded_config.use_upstream_proxy)
        self.auto_load_var.set(loaded_config.auto_load)
        self.auto_retry_var.set(loaded_config.auto_retry)
        if loaded_config.round_robin and not self._round_robin:
            self._first_text_disabled_at = time.monotonic()
        self._round_robin = loaded_config.round_robin
        self.round_robin_var.set(self._round_robin)
        if self._first_text_timeout_enabled and not loaded_config.first_text_timeout:
            self._first_text_disabled_at = time.monotonic()
        self._first_text_timeout_enabled = loaded_config.first_text_timeout
        self.first_text_timeout_var.set(loaded_config.first_text_timeout)
        self.codex_retry_service.set_enabled(loaded_config.auto_retry)
        self.quota_recovery_service.set_enabled(loaded_config.auto_retry)
        self.quota_warmup_var.set(loaded_config.quota_warmup)
        self.quota_warmup_model_var.set(loaded_config.quota_warmup_model)
        self.auto_reset_credit_var.set(loaded_config.auto_reset_credit)
        self.auth_reset_credit_service.set_auto_use_enabled(loaded_config.auto_reset_credit)
        self.cloud_s3_address_var.set(loaded_config.cloud_s3_address)
        self.cloud_bucket_name_var.set(loaded_config.cloud_bucket_name)
        self.cloud_account_var.set(loaded_config.cloud_account)
        self.cloud_password_var.set(loaded_config.cloud_password)
        self._auto_load_enabled = loaded_config.auto_load
        self._active_credential_type = loaded_config.active_credential_type
        self._active_credential_id = loaded_config.active_credential_id
        self._relay_previous_model_provider_line = loaded_config.relay_previous_model_provider_line
        if self._is_relay_active() and self.relay_config_service.get_relay(self._active_credential_id) is None:
            self._active_credential_type = CREDENTIAL_TYPE_CODEX_AUTH
            self._active_credential_id = ""
        self._refresh_credential_mode_state()
        self._sync_proxy_config_cache()
        self._refresh_cloud_sync_config_fields()

    def _refresh_cloud_sync_config_fields(self) -> None:
        if self._cloud_sync_config_vars is None:
            return
        s3_address_var, bucket_name_var, account_var, password_var = self._cloud_sync_config_vars
        self._cloud_sync_config_trace_enabled = False
        try:
            s3_address_var.set(self.cloud_s3_address_var.get())
            bucket_name_var.set(self.cloud_bucket_name_var.get())
            account_var.set(self.cloud_account_var.get())
            password_var.set(self.cloud_password_var.get())
        finally:
            self._cloud_sync_config_trace_enabled = True

    def _on_use_upstream_proxy_toggled(self) -> None:
        if not self._refresh_config():
            return
        if self.service.process and self.service.process.poll() is None:
            print("[ProxyWindow] 二级代理配置已变更，正在重启代理使配置立即生效", flush=True)
            self._restart_proxy_server_async()

    def _on_upstream_proxy_edited(self, _event: tk.Event | None = None) -> str:
        """输入框修改完成后刷新配置，并在代理运行时重启使其立即生效。"""
        if not self._refresh_config():
            return "break"
        if self.service.process and self.service.process.poll() is None:
            print("[ProxyWindow] 二级代理地址已变更，正在重启代理使配置立即生效", flush=True)
            self._restart_proxy_server_async()
        return "break"

    def _get_auto_load_target_refresh_token(self) -> str:
        with self._auto_load_lock:
            return self._auto_load_target_refresh_token if self._auto_load_enabled and not self._is_relay_active() else ""

    def _get_auto_load_marks(self) -> tuple[str, str]:
        current_refresh_token = ""
        for row in self.auth_sync_service.list_auth_rows():
            if row.current:
                current_refresh_token = row.refresh_token
                break
        return current_refresh_token, self._get_auto_load_target_refresh_token()

    def _get_auto_load_target_access_token(self) -> str:
        with self._auto_load_lock:
            return self._auto_load_target_access_token if self._auto_load_enabled and not self._is_relay_active() else ""

    def _get_auto_load_target_auth_payload(self) -> str:
        if self._is_relay_active():
            relay = self.relay_config_service.get_relay(self._active_credential_id)
            if relay is None:
                return json.dumps({"credential_type": CREDENTIAL_TYPE_CODEX_AUTH}, ensure_ascii=False)
            return json.dumps(
                {
                    "credential_type": CREDENTIAL_TYPE_RELAY_API,
                    "credential_id": relay.credential_id,
                    "access_token": relay.api_key,
                    "account_id": "",
                    "base_url": relay.base_url,
                    "relay_model": relay.model,
                },
                ensure_ascii=False,
            )
        rows = self.auth_sync_service.list_auth_rows()
        disabled = [row for row in rows if row.disabled]
        disabled_digests = {sha256(row.access_token.encode()).hexdigest() for row in disabled if row.access_token}
        disabled_ids = {row.account_id for row in disabled if row.account_id}
        with self._auto_load_lock:
            manual = not self._auto_load_enabled
            token = self._auto_load_target_access_token
            account_id = self._auto_load_target_account_id
        if manual:
            token, account_id = self.auth_sync_service.get_current_access_auth()
        blocked = account_id in disabled_ids or sha256(token.encode()).hexdigest() in disabled_digests
        if blocked:
            token = account_id = ""
        round_robin = self._round_robin_enabled()
        with self._auto_load_lock:
            now = time.monotonic()
            recoveries = {thread: (turn, accounts) for thread, (turn, accounts, expires)
                          in getattr(self, "_round_robin_recovery", {}).items() if expires > now}
        return json.dumps(
            {
                "credential_type": CREDENTIAL_TYPE_CODEX_AUTH,
                "access_token": token,
                "account_id": account_id,
                "manual_auth": manual,
                "manual_auth_blocked": manual and blocked,
                "disabled_token_digests": sorted(disabled_digests),
                "disabled_account_ids": sorted(disabled_ids),
                "first_text_timeout": self._first_text_timeout_enabled and not round_robin,
                "round_robin_accounts": [
                    (sha256(self._auth_cooldown.key(row).encode()).hexdigest(), row.access_token, row.account_id)
                    for row in self._round_robin_rows(rows)
                ] if round_robin else None,
                "round_robin_recovery": recoveries if round_robin else {},
                "first_text_disabled_at": getattr(self, "_first_text_disabled_at", 0.0),
            },
            ensure_ascii=False,
        )

    def _start_auto_load_control_server(self) -> int:
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(("127.0.0.1", 0))
        server.listen(5)
        server.settimeout(0.5)
        self._auto_load_control_socket = server
        port = server.getsockname()[1]
        Thread(target=self._run_auto_load_control_server, args=(server,), daemon=True).start()
        return port

    def _run_auto_load_control_server(self, server: socket.socket) -> None:
        while not self._auto_load_control_stop.is_set():
            try:
                conn, _addr = server.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with conn:
                try:
                    conn.settimeout(0.1)
                    try:
                        chunks = bytearray()
                        while b"\n" not in chunks and len(chunks) < 256 * 1024:
                            chunk = conn.recv(65536)
                            if not chunk:
                                break
                            chunks.extend(chunk)
                        payload = chunks.decode("utf-8", errors="strict").strip()
                    except socket.timeout:
                        payload = ""
                    if payload.startswith(ProxyControlMessage.MODEL_AUTH_USED + " "):
                        parts = payload.split()
                        if len(parts) == 2:
                            self._post_ui(lambda token=parts[1]: self._on_model_auth_used(token))
                        continue
                    if payload.startswith(ProxyControlMessage.USED + " "):
                        parts = payload.split()
                        token = parts[1] if len(parts) >= 2 else ""
                        if token:
                            scope = parts[2] if len(parts) >= 3 else ""
                            self._post_ui(
                                lambda value=token, tag=scope: self._on_auto_load_access_token_used(value, tag)
                            )
                        continue
                    if payload.startswith(ProxyControlMessage.RATE_LIMIT + " "):
                        parts = payload.split()
                        cause = ""
                        if len(parts) in (3, 5):
                            label, _, seconds = parts[-1].partition(":")
                            if label in ("capacity", "http_429") and (not seconds or seconds.isascii() and seconds.isdecimal()):
                                cause = parts.pop()
                        if len(parts) in (2, 4):
                            self._post_ui(lambda values=parts[1:], reason=cause:
                                          self._on_auth_rate_limit(*values, cause=reason))
                        continue
                    if payload.startswith(ProxyControlMessage.FIRST_TEXT_RECOVER + " "):
                        parts = payload.split()
                        if len(parts) == 4:
                            self._post_ui(lambda values=parts[1:]: self._recover_after_load_switch(*values, stalled=True))
                        continue
                    if payload.startswith(ProxyControlMessage.AUTOLOAD_NO_CANDIDATES + " "):
                        parts = payload.split()
                        if len(parts) == 3:
                            self._post_ui(lambda values=parts[1:]: self._on_autoload_no_candidates(*values))
                        continue
                    if payload.startswith(ProxyControlMessage.MODEL_OUTPUT + " "):
                        parts = payload.split()
                        if len(parts) == 4:
                            self._post_ui(lambda values=parts[1:]: self.quota_recovery_service.observe_model_progress(*values))
                        continue
                    parts = payload.split(maxsplit=4)
                    if parts[0:1] == [ProxyControlMessage.RESPONSE_PROGRESS_BACKUP]:
                        args = payload.split()[1:]
                        if len(args) != 1 and not (
                            3 <= len(args) <= 6 and args[1] in ("early", "hard")
                            and all(re.fullmatch(r"[0-9a-f]{64}", value) for value in args[2:])
                        ):
                            continue
                        if not self._closing:
                            reply = conn.dup()
                            self._ui_queue.put(lambda peer=reply, values=args: self._reply_progress_backup(peer, *values))
                        continue
                    if len(parts) >= 3 and parts[0] in (ProxyControlMessage.FIRST_TEXT_DELAY, ProxyControlMessage.FIRST_TEXT_TIMEOUT):
                        try:
                            stamp = float(parts[2])
                            if parts[0] == ProxyControlMessage.FIRST_TEXT_DELAY and len(parts) == 4:
                                delay = float(parts[3])
                                self._post_ui(lambda token=parts[1], at=stamp, seconds=delay:
                                              self._on_first_text_delay(token, at, seconds))
                            elif parts[0] == ProxyControlMessage.FIRST_TEXT_TIMEOUT:
                                phase = parts[3] if len(parts) >= 4 else "text"
                                started_at = float(parts[4]) if len(parts) == 5 else stamp
                                if not self._closing:
                                    reply = conn.dup()
                                    self._ui_queue.put(lambda token=parts[1], at=stamp, peer=reply,
                                                       reason=phase, started=started_at:
                                                       self._reply_first_text_timeout(peer, token, at, reason, started))
                        except (OSError, ValueError):
                            pass
                        continue
                    if payload.startswith(ProxyControlMessage.RATE_LIMIT_MISS + " "):
                        parts = payload.split()
                        if len(parts) == 2:
                            self._post_ui(lambda token=parts[1]: self._on_auth_rate_limit_miss(token))
                        continue
                    if payload.startswith(ProxyControlMessage.KILL_RESULT + " "):
                        parts = payload.split()
                        try:
                            killed = int(parts[1]) if len(parts) >= 2 else 0
                        except ValueError:
                            killed = 0
                        self._post_ui(lambda value=killed: self._record_proxy_kill_result(value))
                        continue
                    if payload.startswith(ProxyControlMessage.MANUAL_KILL_RESULT + " "):
                        parts = payload.split()
                        try:
                            killed = int(parts[1]) if len(parts) >= 2 else 0
                            tracked = int(parts[2]) if len(parts) >= 3 else killed
                            reset = int(parts[3]) if len(parts) >= 4 else killed
                        except ValueError:
                            killed = 0
                            tracked = 0
                            reset = 0
                        self._post_ui(
                            lambda value=killed, total=tracked, reset_count=reset: self._record_manual_proxy_kill_result(
                                value,
                                total,
                                reset_count,
                            )
                        )
                        continue
                    if payload.startswith(ProxyControlMessage.TOKEN_SPEED + " "):
                        try:
                            data = json.loads(payload.removeprefix(ProxyControlMessage.TOKEN_SPEED + " "))
                        except ValueError:
                            continue
                        if isinstance(data, dict):
                            try:
                                self._token_history_service.record_report(data).result(timeout=0.15)
                            except Exception:
                                continue
                            conn.sendall(b"OK\n")
                            self._post_ui(lambda value=data: self._update_token_speed(value))
                        continue
                    if payload.startswith(ProxyControlMessage.TRAFFIC + " "):
                        parts = payload.split()
                        if len(parts) == 3:
                            try:
                                up_bytes = int(parts[1])
                                down_bytes = int(parts[2])
                            except ValueError:
                                continue
                            self._post_ui(lambda up=up_bytes, down=down_bytes: self._on_proxy_traffic_update(up, down))
                        continue
                    if payload == ProxyControlMessage.RESELECT:
                        self._post_ui(self._recompute_auto_load_target)
                        continue
                    if payload == ProxyControlMessage.PINGPONG:
                        scope = self._consume_proxy_kill_pending() or PROXY_ACK_NO
                        conn.sendall((scope + "\n").encode("utf-8"))
                        continue
                    if payload == ProxyControlMessage.MANUAL_KILL:
                        conn.sendall(((PROXY_ACK_YES + "\n") if self._consume_manual_proxy_kill_pending() else (PROXY_ACK_NO + "\n")).encode("utf-8"))
                        continue
                    if payload == ProxyControlMessage.IDLE_TIMEOUT:
                        continue
                    if payload == ProxyControlMessage.AUTH:
                        conn.sendall((self._get_auto_load_target_auth_payload() + "\n").encode("utf-8"))
                        continue
                    if payload == ProxyControlMessage.FIRST_TEXT_STATUS:
                        reply = PROXY_ACK_YES if self._first_text_timeout_enabled and not self._round_robin_enabled() else PROXY_ACK_NO
                        disabled_at = getattr(self, "_first_text_disabled_at", 0.0)
                        conn.sendall(f"{reply} {disabled_at}\n".encode("utf-8"))
                        continue
                    token = self._get_auto_load_target_access_token()
                    conn.sendall((token + "\n").encode("utf-8"))
                except (OSError, UnicodeError):
                    continue

    def _schedule_refresh_traffic(self) -> None:
        if self._traffic_refresh_pending:
            return
        self._traffic_refresh_pending = True
        try:
            self._post_ui(self._refresh_traffic_table)
        except tk.TclError:
            self._traffic_refresh_pending = False

    def _refresh_traffic_table(self) -> None:
        self._traffic_refresh_pending = False
        try:
            self.refresh_auth_files(update_status=False)
        except tk.TclError:
            pass

    def _set_busy(self, busy: bool) -> None:
        self.toggle_button.config(state=tk.DISABLED if busy else tk.NORMAL)
        if busy:
            self.toggle_button.config(text="启动中...")
        self._set_config_editable(not busy)

    def _set_config_editable(self, enabled: bool) -> None:
        state = tk.NORMAL if enabled else tk.DISABLED
        if self._port_entry is not None:
            self._port_entry.config(state=state)
        if self._upstream_entry is not None:
            self._upstream_entry.config(state=state)

    def _update_toggle_button(self) -> None:
        if self.service.process and self.service.process.poll() is None:
            self.toggle_button.config(text="停止服务器")
        else:
            self.toggle_button.config(text="一键启动服务器")

    def toggle_server(self) -> None:
        if self.service.process and self.service.process.poll() is None:
            self.stop_server()
            return
        self.start_server()

    def start_server(self, *, on_ready: Callable[[], None] | None = None) -> None:
        print("启动中...")
        self._service_status_var.set("正在启动代理服务…")
        if not self._refresh_config():
            print("代理未启动")
            self._set_busy(False)
            return
        if self.service.process and self.service.process.poll() is None:
            print(f"代理正在运行: {self.service.config.host}:{self.service.config.port}")
            self._update_toggle_button()
            self._set_busy(False)
            (on_ready or self.refresh_installs)()
            return
        self._set_busy(True)
        Thread(target=self._start_server_worker, args=(on_ready,), daemon=True).start()

    def _start_server_worker(self, on_ready: Callable[[], None] | None = None) -> None:
        try:
            os.environ["AUTOLOAD_CONTROL_PORT"] = str(self._auto_load_control_port)
            ok, message = self.service.run()
        except Exception as exc:
            self._post_ui(lambda error=str(exc): self._start_failed(error))
            return
        if not ok:
            self._post_ui(lambda: self._start_failed(message))
            return
        self._post_ui(lambda: self._start_succeeded(on_ready))

    def _start_failed(self, message: str) -> None:
        print("代理未启动")
        self._service_status_var.set(f"代理启动失败：{message}")
        self._update_toggle_button()
        self._set_busy(False)
        messagebox.showerror("启动失败", message)

    def _start_succeeded(self, on_ready: Callable[[], None] | None = None) -> None:
        print(f"代理已启动: {self.service.config.host}:{self.service.config.port}")
        if not self._is_relay_active():
            proxy_url = f"http://127.0.0.1:{self.service.config.port}"
            ok, message = self.codex_local_config_service.set_proxy_environment(proxy_url)
            if not ok:
                print(f"[ProxyWindow] 写入 Codex 代理环境失败: {message}", flush=True)
                messagebox.showerror("负载代理配置失败", message)
        self._service_status_var.set(f"代理运行中：127.0.0.1:{self.service.config.port}")
        self._update_toggle_button()
        self._set_busy(False)
        # 监听端口保持锁定；二级代理地址允许在运行中修改，失焦/回车时会自动重启代理。
        if self._port_entry is not None:
            self._port_entry.config(state=tk.DISABLED)
        if self._upstream_entry is not None:
            self._upstream_entry.config(state=tk.NORMAL)
        (on_ready or self.refresh_installs)()

    def stop_server(self) -> None:
        self._stop_timezone_proxies()
        self.service.stop()
        self.codex_local_config_service.set_proxy_environment(None)
        print("代理已停止")
        self._service_status_var.set("代理已停止，点击“启动服务器”后才能启动 Codex")
        self._update_toggle_button()
        self._set_busy(False)
        self._set_config_editable(True)

    def _diagnose(self):
        from app.services.self_test import diagnostics
        from tkinter import filedialog

        def show(report):
            self._diagnose_button.config(state=tk.NORMAL)
            detail = "\n".join(f"{key}    {value}" for key, value in report.items())
            if messagebox.askyesno("环境诊断", detail + "\n\n是否导出以上信息？"):
                path = filedialog.asksaveasfilename(initialfile="diagnostics.json", defaultextension=".json")
                if path:
                    try:
                        Path(path).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
                    except OSError as exc:
                        messagebox.showerror("保存失败", str(exc))

        def worker():
            try:
                report = diagnostics(self.service)
            except Exception as exc:
                report = {"诊断异常": type(exc).__name__}
            self._post_ui(lambda: show(report))

        self._diagnose_button.config(state=tk.DISABLED)
        Thread(target=worker, daemon=True).start()

    def install_certificate(self) -> None:
        ok, message = self.service.install_certificate()
        if ok:
            messagebox.showinfo("安装结果", message)
        else:
            messagebox.showerror("安装失败", message)

    def check_for_updates(self) -> None:
        if self._checking_update or self._downloading_update:
            return
        self._checking_update = True
        self._update_status_var.set("检查更新中...")
        self._set_update_button_busy("...")
        Thread(target=self._check_for_updates_worker, daemon=True).start()

    def _check_for_updates_worker(self) -> None:
        latest_tag = ""
        latest_url = _RELEASES_URL
        asset_name = ""
        asset_url = ""
        error = ""
        try:
            request = Request(
                _LATEST_RELEASE_API_URL,
                headers={
                    "Accept": "application/vnd.github+json",
                    "User-Agent": f"CodexSeesionManager/{APP_VERSION}",
                },
            )
            with self._open_update_url(request, timeout=15) as response:
                payload = json.loads(response.read().decode("utf-8", errors="replace"))
            if isinstance(payload, dict):
                latest_tag = str(payload.get("tag_name") or "").strip()
                latest_url = str(payload.get("html_url") or "").strip() or _RELEASES_URL
                asset = self._select_release_asset(payload)
                if asset is not None:
                    self._update_digest = asset["digest"]
                    asset_name = str(asset.get("name") or "").strip()
                    asset_url = str(asset.get("browser_download_url") or "").strip()
            if not latest_tag:
                error = "未获取到最新版本号。"
        except (HTTPError, URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
            error = str(exc)

        try:
            self._post_ui(
                lambda tag=latest_tag,
                url=latest_url,
                download_name=asset_name,
                download_url=asset_url,
                message=error: self._finish_check_for_updates(
                    tag,
                    url,
                    download_name,
                    download_url,
                    message,
                )
            )
        except tk.TclError:
            pass

    def _finish_check_for_updates(
        self,
        latest_tag: str,
        latest_url: str,
        asset_name: str,
        asset_url: str,
        error: str,
    ) -> None:
        self._checking_update = False
        self._set_update_button_idle()

        if error:
            self._update_status_var.set("")
            messagebox.showerror("检查更新失败", error)
            return

        current_version = self._parse_semver(APP_VERSION)
        latest_version = self._parse_semver(latest_tag)
        if current_version is None:
            self._update_status_var.set("")
            messagebox.showerror("检查更新失败", f"当前版本号格式不正确: {APP_VERSION}")
            return
        if latest_version is None:
            self._update_status_var.set("")
            messagebox.showerror("检查更新失败", f"远端版本号格式不正确: {latest_tag}\n\n版本号需要使用 0.0.0 格式。")
            return
        if latest_version <= current_version:
            self._update_status_var.set("")
            messagebox.showinfo("检查更新", f"当前已是最新版本。\n\n当前版本: {APP_VERSION}")
            return

        if not asset_url:
            self._update_status_var.set("")
            if messagebox.askyesno(
                "发现新版本",
                f"当前版本: {APP_VERSION}\n最新版本: {latest_tag}\n\n未找到可下载文件，是否打开发布页面？",
            ):
                webbrowser.open(latest_url or _RELEASES_URL)
            return

        if messagebox.askyesno(
            "发现新版本",
            f"当前版本: {APP_VERSION}\n最新版本: {latest_tag}\n\n是否立即更新并重启？\n下载完成后，程序将自动退出、安装更新并重新启动。",
        ):
            self._download_update(asset_name, asset_url)
        else:
            self._update_status_var.set("")

    def _parse_semver(self, version: str) -> tuple[int, int, int] | None:
        match = re.fullmatch(r"[vV]?(\d+)\.(\d+)\.(\d+)(?:[-+].*)?", version.strip())
        if not match:
            return None
        return int(match.group(1)), int(match.group(2)), int(match.group(3))

    def _open_update_url(self, request: Request, timeout: float):
        normalized_proxy = self._normalize_update_proxy_url(self._get_proxy_for_usage_request())
        if not normalized_proxy:
            return urlopen(request, timeout=timeout)
        opener = build_opener(ProxyHandler({"http": normalized_proxy, "https": normalized_proxy}))
        return opener.open(request, timeout=timeout)

    def _normalize_update_proxy_url(self, proxy_url: str) -> str:
        value = proxy_url.strip()
        if not value:
            return ""
        if "://" not in value:
            value = f"http://{value}"
        return value

    def _select_release_asset(self, payload: dict[str, object]) -> dict[str, object] | None:
        return select_asset(payload)

    def _download_update(self, asset_name: str, asset_url: str) -> None:
        if self._downloading_update:
            return
        self._downloading_update = True
        self._update_status_var.set("下载更新中...")
        self._set_update_button_busy("↓")
        Thread(target=self._download_update_worker, args=(asset_name, asset_url), daemon=True).start()

    def _download_update_worker(self, asset_name: str, asset_url: str) -> None:
        download_path: Path | None = None
        error = ""
        try:
            safe_name = Path(asset_name or "CodexSeesionManager-update.zip").name
            updates_dir = self._updates_dir()
            updates_dir.mkdir(parents=True, exist_ok=True)
            download_path = updates_dir / safe_name
            temp_path = download_path.with_suffix(download_path.suffix + ".tmp")

            request = Request(
                asset_url,
                headers={"User-Agent": f"CodexSeesionManager/{APP_VERSION}"},
            )
            with self._open_update_url(request, timeout=60) as response, temp_path.open("wb") as target:
                digest = sha256()
                total_size = int(response.headers.get("Content-Length") or 0)
                downloaded = 0
                last_percent = -1
                while True:
                    chunk = response.read(_UPDATE_CHUNK_SIZE)
                    if not chunk:
                        break
                    target.write(chunk)
                    digest.update(chunk)
                    downloaded += len(chunk)
                    if total_size > 0:
                        percent = min(100, int(downloaded * 100 / total_size))
                        if percent != last_percent:
                            last_percent = percent
                            self._post_update_progress(percent)
            if "sha256:" + digest.hexdigest() != self._update_digest:
                temp_path.unlink(missing_ok=True)
                raise OSError("安装包校验失败，已取消更新")
            temp_path.replace(download_path)
            if sys.platform == "darwin":
                self._post_ui(lambda: self._update_status_var.set("正在验证新版本…"))
                start_mac_update(download_path)
        except (HTTPError, URLError, TimeoutError, OSError, RuntimeError) as exc:
            error = str(exc)

        try:
            self._post_ui(lambda path=download_path, message=error: self._finish_download_update(path, message))
        except tk.TclError:
            pass

    def _finish_download_update(self, download_path: Path | None, error: str) -> None:
        self._downloading_update = False
        self._set_update_button_idle()

        if error or download_path is None:
            messagebox.showerror("更新下载失败", error or "下载文件不存在。")
            return

        self._update_status_var.set("更新包下载完成")
        if sys.platform == "darwin":
            self._shutdown_for_update()
            return
        self._install_update(download_path)

    def _install_update(self, download_path: Path) -> None:
        error = ""
        script_path: Path | None = None
        try:
            source_dir = self._extract_update_package(download_path)
            if not (source_dir / "codex_session.exe").is_file():
                raise RuntimeError("更新包缺少 Windows 主程序")
            for protected in ("auth", "config.json", ".mitmproxy", "data", "logs", _UPDATES_DIR_NAME):
                if (source_dir / protected).exists():
                    raise RuntimeError("更新包包含用户数据目录或配置，已取消安装")
            script_path = self._write_update_script(source_dir)
        except (OSError, zipfile.BadZipFile, RuntimeError) as exc:
            error = str(exc)

        if error or script_path is None:
            messagebox.showerror("更新安装失败", error or "未能创建更新脚本。")
            return

        try:
            subprocess.Popen(
                ["cmd.exe", "/c", str(script_path)],
                cwd=str(app_root()),
                creationflags=getattr(subprocess, "CREATE_NEW_CONSOLE", 0),
            )
        except OSError as exc:
            messagebox.showerror("更新安装失败", str(exc))
            return
        self._shutdown_for_update()

    def _extract_update_package(self, download_path: Path) -> Path:
        updates_dir = self._updates_dir()
        extract_root = updates_dir / _UPDATE_EXTRACT_DIR_NAME
        if extract_root.exists():
            shutil.rmtree(extract_root)
        extract_root.mkdir(parents=True, exist_ok=True)

        with zipfile.ZipFile(download_path) as archive:
            archive.extractall(extract_root)

        candidates = [path for path in extract_root.iterdir() if path.is_dir()]
        files = [path for path in extract_root.iterdir() if path.is_file()]
        if len(candidates) == 1 and not files:
            return candidates[0]
        return extract_root

    def _write_update_script(self, source_dir: Path) -> Path:
        root_dir = app_root()
        script_path = self._updates_dir() / _UPDATE_SCRIPT_NAME
        script_path.parent.mkdir(parents=True, exist_ok=True)
        restart_command = self._build_update_restart_command(root_dir)
        script = f"""@echo off
setlocal
chcp 65001 >nul
set "PID={os.getpid()}"
set "SRC={source_dir}"
set "DST={root_dir}"
set "LOG={root_dir}\\{_UPDATES_DIR_NAME}\\update-error.log"
set /a WAIT_SECONDS=0

:wait_app
tasklist /FI "PID eq %PID%" /NH | findstr /R /C:" %PID% " >nul
if not errorlevel 1 (
  set /a WAIT_SECONDS+=1
  if %WAIT_SECONDS% GEQ 120 (
    echo Update cancelled: application is still running.>"%LOG%"
    exit /b 1
  )
  timeout /t 1 /nobreak >nul
  goto wait_app
)

if not exist "%SRC%\\" (
  echo Update source does not exist: %SRC%>"%LOG%"
  pause
  exit /b 1
)
if not exist "%DST%\\" (
  echo Update destination does not exist: %DST%>"%LOG%"
  pause
  exit /b 1
)

robocopy "%SRC%" "%DST%" /E /COPY:DAT /R:10 /W:1 /XD "{_UPDATES_DIR_NAME}" >nul
set "RC=%ERRORLEVEL%"
if %RC% GEQ 8 (
  echo Update failed with robocopy code %RC%>"%LOG%"
  pause
  exit /b %RC%
)

rmdir /s /q "%DST%\\{_UPDATES_DIR_NAME}\\{_UPDATE_EXTRACT_DIR_NAME}" 2>nul
del /q "%DST%\\{_UPDATES_DIR_NAME}\\*.zip" 2>nul
del /q "%DST%\\{_UPDATES_DIR_NAME}\\*.tmp" 2>nul
{restart_command}
del "%~f0" >nul 2>nul
"""
        script_path.write_text(script, encoding="utf-8")
        return script_path

    def _build_update_restart_command(self, root_dir: Path) -> str:
        if getattr(sys, "frozen", False):
            exe_path = root_dir / "codex_session.exe"
            return f'start "" /D "{root_dir}" "{exe_path}"'
        script_path = Path(sys.argv[0]).resolve()
        return f'start "" /D "{root_dir}" "{sys.executable}" "{script_path}"'

    def _post_update_progress(self, percent: int) -> None:
        try:
            self._post_ui(lambda value=percent: self._set_update_progress(value))
        except tk.TclError:
            pass

    def _set_update_progress(self, percent: int) -> None:
        value = max(0, min(percent, 100))
        self._update_status_var.set(f"下载更新 {value}%")
        if self._check_update_button is not None:
            self._check_update_button.config(text=f"{value}%")

    def _updates_dir(self) -> Path:
        return data_root() / _UPDATES_DIR_NAME

    def _cleanup_old_update_files(self) -> None:
        updates_dir = self._updates_dir()
        if not updates_dir.exists():
            return
        for path in updates_dir.iterdir():
            try:
                if path.is_dir():
                    shutil.rmtree(path)
                elif path.name != "update-error.log":
                    path.unlink()
            except OSError as exc:
                print(f"[Update] 清理旧更新文件失败: {path} {exc}", flush=True)

    def _open_file_location(self, path: Path) -> None:
        if sys.platform == "win32":
            subprocess.Popen(["explorer", "/select,", str(path)])
            return
        if sys.platform == "darwin":
            subprocess.Popen(["open", "-R", str(path)])
            return
        webbrowser.open(path.parent.as_uri())

    def _set_update_button_busy(self, text: str) -> None:
        if self._check_update_button is not None:
            self._check_update_button.config(text=text, state=tk.DISABLED)

    def _set_update_button_idle(self) -> None:
        if self._check_update_button is not None:
            self._check_update_button.config(text="↻", state=tk.NORMAL)

    def refresh_all(self, *, on_success: Callable[[list[CodexInstallRow]], None] | None = None) -> None:
        def finish(rows: list[CodexInstallRow]) -> None:
            try:
                auth_count = self.refresh_auth_files(update_status=False)
            except Exception as exc:
                self._service_status_var.set(f"刷新授权列表失败：{exc}")
                print(f"[ProxyWindow] 刷新授权列表失败：{exc}", flush=True)
                return
            print(f"已刷新 {len(rows)} 项 / {auth_count} 个文件")
            if on_success is not None:
                on_success(rows)

        self.refresh_installs(update_status=False, on_success=finish)

    def update_auth(self) -> None:
        if not self._refresh_config():
            return
        proxy_url = self._upstream_proxy if self._use_upstream_proxy else ""
        row = self._get_selected_auth_row()
        credentials = None
        if isinstance(row, AuthFileRow):
            credentials = LoginCredentials.from_dict(self.auth_sync_service.get_login_credentials(row.refresh_token))
            if not credentials.email:
                credentials.email = row.email
        try:
            self._auth_login_busy = True
            if self._update_auth_button is not None:
                self._update_auth_button.config(text="更新授权", state=tk.NORMAL)
            self.auth_login_service.start_login(
                proxy_url, log=lambda message: print(message, flush=True),
                credentials=credentials,
            )
            if self._login_credentials_window is not None and self._login_credentials_window.winfo_exists():
                self._login_credentials_window.destroy()
            self._login_credentials_window = show_login_credentials(self.root, credentials or LoginCredentials())
        except Exception as exc:
            self._set_auth_login_idle()
            messagebox.showerror("更新授权失败", str(exc))

    def _set_auth_login_idle(self) -> None:
        self._auth_login_busy = False
        if self._update_auth_button is not None:
            self._update_auth_button.config(text="更新授权", state=tk.NORMAL)

    def _finish_update_auth(self, result: AuthLoginResult | None, error: str, session_id: int) -> None:
        if session_id != self.auth_login_service.session_id:
            return
        self._set_auth_login_idle()
        if self._login_credentials_window is not None and self._login_credentials_window.winfo_exists():
            self._login_credentials_window.destroy()
        self._login_credentials_window = None
        if error:
            messagebox.showerror("更新授权失败", error)
            return

        self.refresh_auth_files(update_status=False)
        self.auth_usage_service.request_refresh()
        self._recompute_auto_load_target()
        account_text = result.account_id if result is not None and result.account_id else "未知账号"
        print(f"[ProxyWindow] 授权已保存: {account_text}", flush=True)

    def correct_traffic(self) -> None:
        if self._correct_traffic_refreshing or self._correct_traffic_after_id is not None:
            return
        self._correct_traffic_refreshing = True
        if self._correct_traffic_button is not None:
            self._correct_traffic_button.config(text="刷新额度中", state=tk.DISABLED)
        Thread(target=self._refresh_quota_before_correct_traffic_worker, daemon=True).start()

    def _refresh_quota_before_correct_traffic_worker(self) -> None:
        error = ""
        try:
            self.auth_usage_service.refresh_once()
        except Exception as exc:
            error = str(exc)
        try:
            self._post_ui(lambda value=error: self._finish_correct_traffic_quota_refresh(value))
        except tk.TclError:
            pass

    def _finish_correct_traffic_quota_refresh(self, error: str) -> None:
        self._correct_traffic_refreshing = False
        if error:
            print(f"[ProxyWindow] 矫正流量前刷新额度失败: {error}", flush=True)
        self._apply_pending_quota_items()
        self.refresh_auth_files(update_status=False)
        self._request_manual_proxy_kill()
        self._start_correct_traffic_countdown()

    def clean_auth_files(self) -> None:
        if self._clean_auth_refreshing:
            return
        self._clean_auth_refreshing = True
        if self._clean_auth_button is not None:
            self._clean_auth_button.config(text="刷新额度中", state=tk.DISABLED)
        Thread(target=self._clean_auth_files_worker, daemon=True).start()

    def _clean_auth_files_worker(self) -> None:
        refreshed_items: list[AuthQuotaItem] = []
        error = ""
        try:
            refreshed_items = self.auth_usage_service.refresh_once()
        except Exception as exc:
            error = str(exc)
        try:
            self._post_ui(lambda items=refreshed_items, value=error: self._finish_clean_auth_refresh(items, value))
        except tk.TclError:
            pass

    def _finish_clean_auth_refresh(self, refreshed_items: list[AuthQuotaItem], error: str) -> None:
        self._clean_auth_refreshing = False
        if self._clean_auth_button is not None:
            self._clean_auth_button.config(text="清理授权", state=tk.NORMAL)
        if error:
            messagebox.showerror("清理授权失败", f"刷新额度失败: {error}")
            return

        self._apply_pending_quota_items()
        rows = self.auth_sync_service.list_auth_rows()
        refreshed_tokens = {
            item.refresh_token
            for item in refreshed_items
            if item.refresh_token and self._is_normal_quota(item.quota)
        }
        delete_rows = self._build_clean_auth_delete_rows(rows, refreshed_tokens)
        self._print_clean_auth_plan(rows, refreshed_tokens, delete_rows)
        self.refresh_auth_files(update_status=False)

        if not delete_rows:
            messagebox.showinfo("清理授权", "没有发现需要清理的无效或重复授权。")
            return

        message = self._build_clean_auth_confirm_message(delete_rows)
        if not messagebox.askyesno("清理授权", message):
            return
        self._delete_clean_auth_rows(delete_rows)

    def refresh_all_tokens(self) -> None:
        if self._refresh_tokens_running:
            return
        if not self._refresh_config():
            return
        if not messagebox.askyesno("一键刷新令牌", "将尝试刷新所有本地授权文件的令牌。\n\n确认现在执行吗？"):
            return
        self._refresh_tokens_running = True
        if self._refresh_tokens_button is not None:
            self._refresh_tokens_button.config(text="刷新中", state=tk.DISABLED)
        proxy_url = self._upstream_proxy if self._use_upstream_proxy else ""
        Thread(target=self._refresh_all_tokens_worker, args=(proxy_url,), daemon=True).start()

    def _refresh_all_tokens_worker(self, proxy_url: str) -> None:
        result = AuthTokenRefreshResult()
        error = ""
        try:
            result = self.auth_token_refresh_service.refresh_all(proxy_url)
        except Exception as exc:
            error = str(exc)
        try:
            self._post_ui(lambda value=result, message=error: self._finish_refresh_all_tokens(value, message))
        except tk.TclError:
            pass

    def _finish_refresh_all_tokens(self, result: AuthTokenRefreshResult, error: str) -> None:
        self._refresh_tokens_running = False
        if self._refresh_tokens_button is not None:
            self._refresh_tokens_button.config(text="一键刷新令牌", state=tk.NORMAL)
        if error:
            messagebox.showerror("刷新令牌失败", error)
            return

        self.refresh_auth_files(update_status=False)
        self._recompute_auto_load_target()
        message = (
            f"刷新完成。\n\n"
            f"总数: {result.total}\n"
            f"成功: {result.refreshed}\n"
            f"跳过: {result.skipped}\n"
            f"失败: {result.failed}"
        )
        if result.errors:
            message += "\n\n失败详情:\n" + "\n".join(result.errors[:8])
            if len(result.errors) > 8:
                message += f"\n... 还有 {len(result.errors) - 8} 条"
        if result.failed:
            messagebox.showwarning("刷新令牌完成", message)
        else:
            messagebox.showinfo("刷新令牌完成", message)

    def open_low_price_window(self) -> None:
        if self._low_price_window is not None and self._low_price_window.winfo_exists():
            self._low_price_window.lift()
            self._low_price_window.focus_force()
            return

        dialog = tk.Toplevel(self.root)
        self._low_price_window = dialog
        dialog.title("低价购号")
        dialog.transient(self.root)
        dialog.resizable(True, True)
        dialog.protocol("WM_DELETE_WINDOW", self._close_low_price_window)
        self._bind_dialog_close_keys(dialog)
        self._center_child_window_on_screen(dialog, 1320, 520)

        body = ttk.Frame(dialog, padding=12)
        body.pack(fill="both", expand=True)

        action_row = ttk.Frame(body)
        action_row.pack(fill="x", pady=(0, 8))
        self._low_price_refresh_button = ttk.Button(action_row, text="刷新", command=self.refresh_low_price_accounts)
        self._low_price_refresh_button.pack(side="right")

        search_wrap = ttk.Frame(action_row)
        search_wrap.pack(side="left", fill="x", expand=True, padx=(0, 12))
        ttk.Label(search_wrap, text="标题检索").pack(side="left", padx=(0, 8))
        search_entry = ttk.Entry(search_wrap, textvariable=self._low_price_search_var, width=44)
        search_entry.pack(side="left", fill="x", expand=True)
        ttk.Button(search_wrap, text="清空", command=lambda: self._low_price_search_var.set("")).pack(
            side="left", padx=(8, 0)
        )
        ttk.Label(action_row, textvariable=self._low_price_search_status_var).pack(side="right", padx=(0, 12))
        self._low_price_search_var.set("")

        tree_frame = ttk.Frame(body)
        tree_frame.pack(fill="both", expand=True)

        columns = (
            "title",
            "details",
            "price",
            "sales",
            "credit",
            "reviews",
            "marketplaceYears",
            "positiveFeedback",
            "negativeFeedback",
            "storeSales",
        )
        self._low_price_tree = ttk.Treeview(tree_frame, columns=columns, show="headings", selectmode="browse")
        self._low_price_tree.heading("title", text="标题")
        self._low_price_tree.heading("details", text="规格")
        self._low_price_tree.heading("price", text="价格")
        self._low_price_tree.heading("sales", text="销量")
        self._low_price_tree.heading("credit", text="信用")
        self._low_price_tree.heading("reviews", text="评数")
        self._low_price_tree.heading("marketplaceYears", text="店龄")
        self._low_price_tree.heading("positiveFeedback", text="好评")
        self._low_price_tree.heading("negativeFeedback", text="差评")
        self._low_price_tree.heading("storeSales", text="店销")
        self._low_price_tree.column("title", width=430, anchor="w", stretch=True)
        self._low_price_tree.column("details", width=300, anchor="w", stretch=False)
        self._low_price_tree.column("price", width=70, anchor="center", stretch=False)
        self._low_price_tree.column("sales", width=70, anchor="center", stretch=False)
        self._low_price_tree.column("credit", width=60, anchor="center", stretch=False)
        self._low_price_tree.column("reviews", width=70, anchor="center", stretch=False)
        self._low_price_tree.column("marketplaceYears", width=70, anchor="center", stretch=False)
        self._low_price_tree.column("positiveFeedback", width=70, anchor="center", stretch=False)
        self._low_price_tree.column("negativeFeedback", width=60, anchor="center", stretch=False)
        self._low_price_tree.column("storeSales", width=80, anchor="center", stretch=False)
        self._low_price_tree.tag_configure("planKeyword", background="#fff4d6", foreground="#5c4300")
        self._low_price_tree.bind("<Motion>", self._on_low_price_tree_motion)
        self._low_price_tree.bind("<Leave>", lambda _event: self._hide_tooltip())
        self._low_price_tree.bind("<Double-1>", self._on_low_price_tree_double_click)
        self._low_price_tree.bind("<Configure>", lambda _event: self._refresh_low_price_title_cells())
        y_scroll = ttk.Scrollbar(
            tree_frame,
            orient="vertical",
            command=lambda *args: self._low_price_tree_yview(*args),
        )
        self._low_price_tree.configure(
            yscrollcommand=lambda first, last: self._low_price_tree_yscroll(y_scroll, first, last)
        )
        self._low_price_tree.grid(row=0, column=0, sticky="nsew")
        y_scroll.grid(row=0, column=1, sticky="ns")
        tree_frame.rowconfigure(0, weight=1)
        tree_frame.columnconfigure(0, weight=1)
        dialog.bind("<Destroy>", self._on_low_price_window_destroy, add="+")
        self.refresh_low_price_accounts()

    def refresh_low_price_accounts(self) -> None:
        if self._low_price_tree is None or self._low_price_refreshing:
            return
        self._low_price_refresh_generation += 1
        refresh_generation = self._low_price_refresh_generation
        self._clear_low_price_detail_cache()
        self._low_price_refreshing = True
        self._set_low_price_buttons_state()
        proxy_url = self._get_proxy_for_usage_request()
        Thread(target=self._refresh_low_price_accounts_worker, args=(proxy_url, refresh_generation), daemon=True).start()

    def _refresh_low_price_accounts_worker(self, proxy_url: str, refresh_generation: int) -> None:
        try:
            self.low_price_account_service.start_refresh_cycle(proxy_url)
            items_by_product_id: dict[str, LowPriceAccount] = {}
            access_denied = False
            with ThreadPoolExecutor(max_workers=10) as executor:
                html_futures = [
                    executor.submit(self.low_price_account_service.fetch_accounts, proxy_url, page=page)
                    for page in range(1, _LOW_PRICE_FETCH_PAGE_COUNT + 1)
                ]
                catalog_futures = [
                    executor.submit(self.low_price_account_service.fetch_catalog_accounts, proxy_url, page=page)
                    for page in range(1, _LOW_PRICE_FETCH_PAGE_COUNT + 1)
                ]
                wait(html_futures + catalog_futures)
                for future in html_futures + catalog_futures:
                    try:
                        page_items = future.result()
                    except HTTPError as exc:
                        if exc.code != 403:
                            raise
                        exc.close()
                        access_denied = True
                        continue
                    for item in page_items:
                        items_by_product_id.setdefault(item.product_id, item)
            items = list(items_by_product_id.values())
            error = "商品来源拒绝访问（HTTP 403），未能加载商品。" if access_denied and not items else ""
        except Exception as exc:
            items = []
            error = str(exc)
        try:
            self._post_ui(lambda: self._finish_low_price_refresh(items, error, refresh_generation))
        except tk.TclError:
            pass

    def _finish_low_price_refresh(self, items: list[LowPriceAccount], error: str, refresh_generation: int) -> None:
        if refresh_generation != self._low_price_refresh_generation:
            return
        self._low_price_refreshing = False
        self._set_low_price_buttons_state()
        if self._low_price_tree is None:
            return
        if error:
            messagebox.showerror("低价购号刷新失败", error)
            return
        self._low_price_items_by_product_id.clear()
        for item in items:
            seller_info = self._low_price_seller_info_by_product_id.get(item.product_id)
            if seller_info is not None:
                item = self._apply_low_price_seller_info_to_item(item, seller_info)
            self._low_price_items_by_product_id[item.product_id] = item
        self._render_low_price_items()
        self._schedule_low_price_visible_seller_update()

    def _set_low_price_buttons_state(self) -> None:
        if self._low_price_refresh_button is None:
            return
        if not self._low_price_refreshing:
            self._low_price_refresh_button.config(text="刷新", state=tk.NORMAL)
            return
        self._low_price_refresh_button.config(text="刷新中", state=tk.DISABLED)

    def _clear_low_price_detail_cache(self) -> None:
        self._low_price_seller_info_by_product_id.clear()
        self._low_price_details_by_product_id.clear()
        with self._low_price_seller_info_lock:
            self._low_price_seller_info_inflight.clear()
            self._low_price_seller_info_updated.clear()

    def _render_low_price_items(self) -> None:
        if self._low_price_tree is None:
            return
        for item_id in self._low_price_tree.get_children():
            self._low_price_tree.delete(item_id)
        self._low_price_product_id_by_item.clear()
        self._low_price_item_by_product_id.clear()
        self._low_price_titles_by_item.clear()
        self._low_price_details_by_item.clear()
        filtered_items = self._filtered_low_price_items()
        self._low_price_search_status_var.set(f"{len(filtered_items)} / {len(self._low_price_items_by_product_id)}")
        for item in sorted(filtered_items, key=self._low_price_sort_key):
            details = self._low_price_details_by_product_id.get(item.product_id, "")
            item_id = self._low_price_tree.insert(
                "",
                "end",
                values=self._low_price_row_values(item, details),
                tags=("planKeyword",) if self._is_low_price_plan_title(item.title) else (),
            )
            self._low_price_product_id_by_item[item_id] = item.product_id
            self._low_price_item_by_product_id[item.product_id] = item_id
            self._low_price_titles_by_item[item_id] = item.title
            if details:
                self._low_price_details_by_item[item_id] = details
        self._schedule_low_price_visible_seller_update()

    def _filtered_low_price_items(self) -> list[LowPriceAccount]:
        keyword = self._low_price_search_var.get().strip().casefold()
        items = list(self._low_price_items_by_product_id.values())
        if not keyword:
            return items
        return [item for item in items if keyword in item.title.casefold()]

    def _on_low_price_search_changed(self, *_args: object) -> None:
        if self._low_price_tree is None:
            return
        self._render_low_price_items()

    def _low_price_row_values(
        self,
        item: LowPriceAccount,
        details: str = "",
    ) -> tuple[str, str, str, str, str, str, str, str, str, str]:
        return (
            self._format_low_price_title(item.title),
            self._format_low_price_details_summary(details),
            item.price,
            item.sales,
            item.credit,
            item.reviews,
            item.marketplace_years,
            item.positive_feedback,
            item.negative_feedback,
            item.store_sales,
        )

    def _low_price_tree_yview(self, *args: object) -> None:
        if self._low_price_tree is None:
            return
        self._low_price_tree.yview(*args)
        self._schedule_low_price_visible_seller_update()

    def _low_price_tree_yscroll(self, scrollbar: ttk.Scrollbar, first: str, last: str) -> None:
        scrollbar.set(first, last)
        self._schedule_low_price_visible_seller_update()

    def _schedule_low_price_visible_seller_update(self) -> None:
        if self._low_price_tree is None or self._low_price_refreshing:
            return
        if self._low_price_visible_update_after_id is not None:
            try:
                self.root.after_cancel(self._low_price_visible_update_after_id)
            except tk.TclError:
                pass
        try:
            self._low_price_visible_update_after_id = self.root.after(120, self._update_visible_low_price_seller_info)
        except tk.TclError:
            self._low_price_visible_update_after_id = None

    def _update_visible_low_price_seller_info(self) -> None:
        self._low_price_visible_update_after_id = None
        if self._low_price_tree is None or self._low_price_refreshing:
            return
        visible_product_ids = self._get_visible_low_price_product_ids()
        if not visible_product_ids:
            self._schedule_low_price_visible_seller_update()
            return
        proxy_url = self._get_proxy_for_usage_request()
        refresh_generation = self._low_price_refresh_generation
        for product_id in visible_product_ids:
            item = self._low_price_items_by_product_id.get(product_id)
            if item is None or not item.href:
                continue
            cached_info = self._low_price_seller_info_by_product_id.get(product_id)
            cached_details = self._low_price_details_by_product_id.get(product_id)
            if cached_info is not None and cached_details is not None:
                self._apply_low_price_seller_info(product_id, cached_info)
                continue
            with self._low_price_seller_info_lock:
                if (
                    product_id in self._low_price_seller_info_updated
                    or product_id in self._low_price_seller_info_inflight
                ):
                    continue
                self._low_price_seller_info_inflight.add(product_id)
            self._low_price_seller_info_executor.submit(
                self._fetch_low_price_product_info_worker,
                product_id,
                item.href,
                proxy_url,
                refresh_generation,
            )

    def _get_visible_low_price_product_ids(self) -> list[str]:
        if self._low_price_tree is None:
            return []
        visible_product_ids: list[str] = []
        for item_id in self._low_price_tree.get_children():
            if not self._low_price_tree.bbox(item_id):
                continue
            product_id = self._low_price_product_id_by_item.get(item_id, "")
            if product_id:
                visible_product_ids.append(product_id)
        return visible_product_ids

    def _fetch_low_price_product_info_worker(
        self,
        product_id: str,
        href: str,
        proxy_url: str,
        refresh_generation: int,
    ) -> None:
        try:
            with self._low_price_seller_info_lock:
                if refresh_generation != self._low_price_refresh_generation:
                    self._low_price_seller_info_inflight.discard(product_id)
                    return
                if product_id in self._low_price_seller_info_updated:
                    self._low_price_seller_info_inflight.discard(product_id)
                    return
            product_info = self.low_price_account_service.fetch_product_info(href, proxy_url)
            error = ""
        except Exception as exc:
            product_info = LowPriceProductInfo(seller_info=LowPriceSellerInfo())
            error = str(exc)
        try:
            self._post_ui(
                lambda value=product_id, info=product_info, err=error, generation=refresh_generation: self._finish_low_price_product_info_update(
                    value,
                    info,
                    err,
                    generation,
                )
            )
        except tk.TclError:
            pass

    def _finish_low_price_product_info_update(
        self,
        product_id: str,
        product_info: LowPriceProductInfo,
        error: str,
        refresh_generation: int,
    ) -> None:
        with self._low_price_seller_info_lock:
            self._low_price_seller_info_inflight.discard(product_id)
            if refresh_generation != self._low_price_refresh_generation:
                return
            if not error:
                self._low_price_seller_info_updated.add(product_id)
        if error:
            print(f"[ProxyWindow] 更新低价购号详情失败 product_id={product_id}: {error}", flush=True)
            self._apply_low_price_details_text(product_id, "")
            return
        self._low_price_seller_info_by_product_id[product_id] = product_info.seller_info
        self._low_price_details_by_product_id[product_id] = self._format_low_price_details(product_info.variants)
        self._apply_low_price_seller_info(product_id, product_info.seller_info)

    def _apply_low_price_seller_info(self, product_id: str, seller_info: LowPriceSellerInfo) -> None:
        item = self._low_price_items_by_product_id.get(product_id)
        if item is None or self._low_price_tree is None:
            return
        item = self._apply_low_price_seller_info_to_item(item, seller_info)
        self._low_price_items_by_product_id[product_id] = item
        item_id = self._low_price_item_by_product_id.get(product_id, "")
        if item_id and self._low_price_tree.exists(item_id):
            details = self._low_price_details_by_product_id.get(product_id, "")
            if details:
                self._low_price_details_by_item[item_id] = details
            self._low_price_tree.item(
                item_id,
                values=self._low_price_row_values(item, details),
            )

    def _apply_low_price_details_text(self, product_id: str, details: str) -> None:
        item = self._low_price_items_by_product_id.get(product_id)
        if item is None or self._low_price_tree is None:
            return
        self._low_price_details_by_product_id[product_id] = details
        item_id = self._low_price_item_by_product_id.get(product_id, "")
        if item_id and self._low_price_tree.exists(item_id):
            self._low_price_details_by_item[item_id] = details
            self._low_price_tree.item(item_id, values=self._low_price_row_values(item, details))

    def _apply_low_price_seller_info_to_item(
        self,
        item: LowPriceAccount,
        seller_info: LowPriceSellerInfo,
    ) -> LowPriceAccount:
        return replace(
            item,
            credit=seller_info.credit,
            reviews=seller_info.reviews,
            marketplace_years=seller_info.marketplace_years,
            positive_feedback=seller_info.positive_feedback,
            negative_feedback=seller_info.negative_feedback,
            store_sales=seller_info.store_sales,
        )

    def _format_low_price_details(self, variants: tuple[LowPriceProductVariant, ...]) -> str:
        parts: list[str] = []
        for variant in variants:
            name = variant.name.strip()
            if not name:
                continue
            price = variant.price.strip() or "-"
            stock = variant.stock.strip() or "未知"
            parts.append(f"{name} / {price} / {stock}")
        return "\n".join(parts)

    def _format_low_price_details_summary(self, details: str) -> str:
        if not details:
            return ""
        if "/" not in details:
            return details
        values: list[str] = []
        for line in details.splitlines()[:3]:
            parts = [part.strip() for part in line.split("/")]
            if len(parts) < 2 or not parts[0]:
                continue
            name = self._compact_low_price_variant_name(parts[0])
            price = parts[1] if parts[1] != "-" else ""
            stock = parts[2] if len(parts) > 2 else ""
            if price and stock:
                values.append(f"{name}:{price}({stock})")
            elif stock:
                values.append(f"{name}:{stock}")
            else:
                values.append(f"{name}:{price}")
        return "; ".join(values)

    def _compact_low_price_variant_name(self, name: str) -> str:
        replacements = (
            ("ChatGPT Plus", "Plus"),
            ("ChatGPT", "GPT"),
            ("Business Team", "Team"),
            ("GPTMail:Pass:Email acces", "Mail"),
        )
        value = name
        for old, new in replacements:
            value = value.replace(old, new)
        value = " ".join(value.split())
        return value if len(value) <= 18 else f"{value[:18]}..."

    def _low_price_sort_key(self, item: LowPriceAccount) -> tuple[int, int, str]:
        plan_priority = 0 if self._is_low_price_plan_title(item.title) else 1
        return (plan_priority, self._price_sort_value(item.price), -self._sales_sort_value(item.sales), item.product_id)

    def _price_sort_value(self, price: str) -> float:
        normalized = price.replace(",", ".")
        match = re.search(r"\d+(?:\.\d+)?", normalized)
        if not match:
            return float("inf")
        return float(match.group(0))

    def _sales_sort_value(self, sales: str) -> int:
        digits = "".join(re.findall(r"\d+", sales))
        if not digits:
            return 0
        return int(digits)

    def _format_low_price_title(self, title: str) -> str:
        if self._low_price_tree is None:
            return title
        available_width = max(int(self._low_price_tree.column("title", "width")) - 16, 40)
        font = tkfont.nametofont("TkDefaultFont")
        if font.measure(title) <= available_width:
            return title

        ellipsis = "..."
        ellipsis_width = font.measure(ellipsis)
        if ellipsis_width >= available_width:
            return ellipsis

        low = 0
        high = len(title)
        while low < high:
            mid = (low + high + 1) // 2
            if font.measure(title[:mid]) + ellipsis_width <= available_width:
                low = mid
            else:
                high = mid - 1
        return f"{title[:low]}{ellipsis}"

    def _refresh_low_price_title_cells(self) -> None:
        if self._low_price_tree is None:
            return
        for item_id, product_id in self._low_price_product_id_by_item.items():
            item = self._low_price_items_by_product_id.get(product_id)
            if item is None or not self._low_price_tree.exists(item_id):
                continue
            details = self._low_price_details_by_product_id.get(product_id, "")
            self._low_price_tree.item(item_id, values=self._low_price_row_values(item, details))

    def _is_low_price_plan_title(self, title: str) -> bool:
        return re.search(r"\b(team|plus|pro|business)\b", title, re.IGNORECASE) is not None

    def _on_low_price_tree_motion(self, event: tk.Event) -> None:
        if self._low_price_tree is None:
            self._hide_tooltip()
            return
        row_id = self._low_price_tree.identify_row(event.y)
        column = self._low_price_tree.identify_column(event.x)
        title = self._low_price_titles_by_item.get(row_id, "")
        details = self._low_price_details_by_item.get(row_id, "")
        if row_id and column == "#1" and title:
            self._show_tooltip(event.x_root, event.y_root, title)
            return
        if row_id and column == "#2" and details:
            self._show_tooltip(event.x_root, event.y_root, details)
            return
        self._hide_tooltip()

    def _on_low_price_tree_double_click(self, event: tk.Event) -> None:
        if self._low_price_tree is None:
            return
        row_id = self._low_price_tree.identify_row(event.y)
        product_id = self._low_price_product_id_by_item.get(row_id, "")
        item = self._low_price_items_by_product_id.get(product_id)
        if item is None or not item.href:
            return
        webbrowser.open(self._build_low_price_url(item.href))

    def _build_low_price_url(self, href: str) -> str:
        path = href if href.startswith("/") else f"/{href}"
        separator = "&" if "?" in path else "?"
        return f"https://plati.market{path}{separator}ai=1426781"

    def _close_low_price_window(self) -> None:
        if self._low_price_window is not None and self._low_price_window.winfo_exists():
            self._low_price_window.destroy()

    def _on_low_price_window_destroy(self, event: tk.Event) -> None:
        if event.widget is self._low_price_window:
            self._low_price_refresh_generation += 1
            self._low_price_refreshing = False
            if self._low_price_visible_update_after_id is not None:
                try:
                    self.root.after_cancel(self._low_price_visible_update_after_id)
                except tk.TclError:
                    pass
                self._low_price_visible_update_after_id = None
            self._low_price_window = None
            self._low_price_tree = None
            self._low_price_refresh_button = None
            self._low_price_items_by_product_id.clear()
            self._low_price_product_id_by_item.clear()
            self._low_price_item_by_product_id.clear()
            self._low_price_titles_by_item.clear()
            self._low_price_details_by_item.clear()
            self._low_price_details_by_product_id.clear()
            self._low_price_seller_info_by_product_id.clear()
            with self._low_price_seller_info_lock:
                self._low_price_seller_info_inflight.clear()
                self._low_price_seller_info_updated.clear()

    def _start_correct_traffic_countdown(self) -> None:
        if self._correct_traffic_after_id is not None:
            try:
                self.root.after_cancel(self._correct_traffic_after_id)
            except tk.TclError:
                pass
            self._correct_traffic_after_id = None
        self._update_correct_traffic_countdown(5)

    def _update_correct_traffic_countdown(self, seconds: int) -> None:
        if self._correct_traffic_button is None:
            return
        if seconds <= 0:
            self._correct_traffic_button.config(text="矫正流量", state=tk.NORMAL)
            self._correct_traffic_after_id = None
            self.quota_recovery_service.correction_finished()
            return
        self._correct_traffic_button.config(text=f"重置中 {seconds}", state=tk.DISABLED)
        self._correct_traffic_after_id = self.root.after(
            1000,
            lambda: self._update_correct_traffic_countdown(seconds - 1),
        )

    def _get_default_codex_launch_row(self) -> CodexInstallRow | None:
        rows = list(self._rows_by_item.values()) or self._scan_codex_installs()
        if not rows:
            return None
        for row in rows:
            if row.path.replace("/", "\\").endswith("\\app\\ChatGPT.exe"):
                return row
        return rows[0]

    def kill_codex_processes(self) -> None:
        process_rows = self._list_codex_process_rows()
        dialog = tk.Toplevel(self.root)
        dialog.title("结束进程")
        dialog.transient(self.root)
        dialog.resizable(True, True)
        dialog.grab_set()
        self._bind_dialog_close_keys(dialog)
        self._center_child_window(dialog, 520, 430)
        dialog.minsize(520, 430)
        dialog.rowconfigure(0, weight=1)
        dialog.columnconfigure(0, weight=1)

        body = ttk.Frame(dialog, padding=12)
        body.grid(row=0, column=0, sticky="nsew")
        body.rowconfigure(1, weight=1)
        body.columnconfigure(0, weight=1)

        ttk.Label(body, text="选择要强制结束的进程").grid(row=0, column=0, sticky="w")
        tree_frame = ttk.Frame(body)
        tree_frame.grid(row=1, column=0, sticky="nsew", pady=(8, 10))

        process_tree = ttk.Treeview(tree_frame, columns=("pid",), selectmode="extended")
        process_tree.heading("#0", text="进程名称")
        process_tree.heading("pid", text="PID")
        process_tree.column("#0", width=280, anchor="w")
        process_tree.column("pid", width=120, anchor="center", stretch=False)
        y_scroll = ttk.Scrollbar(tree_frame, orient="vertical", command=process_tree.yview)
        process_tree.configure(yscrollcommand=y_scroll.set)
        process_tree.grid(row=0, column=0, sticky="nsew")
        y_scroll.grid(row=0, column=1, sticky="ns")
        tree_frame.rowconfigure(0, weight=1)
        tree_frame.columnconfigure(0, weight=1)

        item_depths: dict[str, int] = {}

        def insert_process(parent: str, row: CodexProcessRow, depth: int) -> None:
            item_id = str(row.pid)
            if item_id in item_depths:
                return
            process_tree.insert(parent, "end", iid=item_id, text=row.name, values=(row.pid,), open=True)
            item_depths[item_id] = depth
            for child in row.children:
                insert_process(item_id, child, depth + 1)

        for process_row in process_rows:
            insert_process("", process_row, 0)
        all_items = tuple(item_depths)
        root_items = process_tree.get_children("")
        if all_items:
            def select_root_process_items() -> None:
                process_tree.selection_set(root_items)
                process_tree.focus(root_items[0])
                process_tree.see(root_items[0])
                process_tree.focus_set()

            dialog.after(0, select_root_process_items)
        else:
            process_tree.insert("", "end", text="未找到 Codex.exe 或 ChatGPT.exe 进程", values=("",))

        button_row = ttk.Frame(dialog, padding=(12, 0, 12, 12))
        button_row.grid(row=1, column=0, sticky="ew")
        button_row.columnconfigure(0, weight=1)
        button_row.columnconfigure(1, weight=0)
        button_row.columnconfigure(2, weight=1)

        def kill_selected() -> None:
            selected_items = [item for item in process_tree.selection() if item in item_depths]
            if not selected_items:
                messagebox.showwarning("结束进程", "请先选择要结束的进程。", parent=dialog)
                return
            messages = self._kill_process_ids([int(item) for item in selected_items], item_depths)
            if messages:
                messagebox.showerror("结束进程失败", "\n".join(messages), parent=dialog)
            dialog.destroy()

        end_button = ttk.Button(button_row, text="结束选中进程", command=kill_selected)
        end_button.grid(row=0, column=1)
        if not all_items:
            end_button.config(state=tk.DISABLED)

        dialog.protocol("WM_DELETE_WINDOW", dialog.destroy)
        dialog.wait_window()

    def _list_codex_process_rows(self) -> list[CodexProcessRow]:
        target_names = {"Codex", "ChatGPT"} if sys.platform == "darwin" else {"codex.exe", "chatgpt.exe"}
        root_processes: list[psutil.Process] = []
        for process in psutil.process_iter(["name"]):
            try:
                name = str(process.info.get("name") or "")
                if (name if sys.platform == "darwin" else name.lower()) in target_names:
                    root_processes.append(process)
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        child_pids = {
            child.pid
            for process in root_processes
            for child in self._safe_children(process, recursive=True)
        }
        roots = [process for process in root_processes if process.pid not in child_pids]
        return [self._build_process_row(process) for process in sorted(roots, key=lambda item: item.pid)]

    def _build_process_row(self, process: psutil.Process) -> CodexProcessRow:
        try:
            process_name = process.name()
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            process_name = "<无法读取>"
        children = [self._build_process_row(child) for child in self._safe_children(process)]
        children.sort(key=lambda row: row.pid)
        return CodexProcessRow(pid=process.pid, name=process_name, children=children)

    def _safe_children(self, process: psutil.Process, recursive: bool = False) -> list[psutil.Process]:
        try:
            return process.children(recursive=recursive)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            return []

    def _kill_process_ids(self, process_ids: list[int], item_depths: dict[str, int]) -> list[str]:
        failed_messages: list[str] = []
        ordered_process_ids = sorted(process_ids, key=lambda pid: item_depths.get(str(pid), 0), reverse=True)
        for process_id in ordered_process_ids:
            if sys.platform == "darwin":
                try:
                    psutil.Process(process_id).terminate()
                except psutil.NoSuchProcess:
                    pass
                except psutil.Error as exc:
                    failed_messages.append(str(exc))
                continue
            result = subprocess.run(
                ["taskkill", "/pid", str(process_id), "/t", "/f"],
                capture_output=True,
                text=True,
                encoding="gbk",
                errors="replace",
            )
            output = (result.stdout or result.stderr).strip()
            if result.returncode != 0:
                failed_messages.append(f"PID {process_id}: {output or '结束失败'}")
        return failed_messages

    def refresh_installs(self, update_status: bool = True, *,
                         on_success: Callable[[list[CodexInstallRow]], None] | None = None) -> None:
        self._pending_install_refreshes += 1
        self._install_refresh_button.config(state=tk.DISABLED)
        future = self._install_refresh_executor.submit(self._scan_codex_installs)
        future.add_done_callback(
            lambda result: self._post_ui(lambda: self._finish_install_refresh(result, update_status, on_success))
        )

    def _finish_install_refresh(self, result: Future[list[CodexInstallRow]], update_status: bool,
                                on_success: Callable[[list[CodexInstallRow]], None] | None) -> None:
        try:
            rows = result.result()
            self._apply_install_rows(rows, update_status)
        except Exception as exc:
            self._service_status_var.set(f"刷新安装项失败：{exc}")
            print(f"[ProxyWindow] 刷新安装项失败：{exc}", flush=True)
            return
        finally:
            self._pending_install_refreshes -= 1
            if not self._pending_install_refreshes:
                self._install_refresh_button.config(state=tk.NORMAL)
        if on_success is not None:
            on_success(rows)

    def _apply_install_rows(self, rows: list[CodexInstallRow], update_status: bool) -> None:
        self._destroy_launch_buttons()
        for item in self.tree.get_children():
            self.tree.delete(item)
        self._rows_by_item.clear()
        if not rows:
            self._service_status_var.set("未检测到 Codex 安装，请先安装 Codex 后点击“刷新”")
        for row in rows:
            item = self.tree.insert("", "end", values=(row.name, row.display_path, row.size, row.version, ""))
            self._rows_by_item[item] = row
        self._schedule_refresh_launch_buttons()
        signature = tuple((row.name, row.display_path, row.size, row.version) for row in rows)
        if update_status and signature != self._last_install_rows_signature:
            print(f"已刷新 {len(rows)} 项")
        self._last_install_rows_signature = signature

    def refresh_auth_files(self, update_status: bool = True) -> int:
        selected_row = self._get_selected_auth_row()
        if isinstance(selected_row, RelayConfig):
            selected_credential_id = selected_row.credential_id
        elif isinstance(selected_row, AuthFileRow):
            selected_credential_id = selected_row.refresh_token
        else:
            selected_credential_id = ""
        selected_item = ""
        for item in self.auth_tree.get_children():
            self.auth_tree.delete(item)
        self._auth_rows_by_item.clear()
        auth_rows = self.auth_sync_service.list_auth_rows()
        relay_rows = self.relay_config_service.list_relays()
        load_refresh_token = self._get_auto_load_target_refresh_token()
        for row in auth_rows:
            item = self.auth_tree.insert(
                "",
                "end",
                values=(
                    "★" if row.current and not self._is_relay_active() else "",
                    self._format_auth_load_mark(row, load_refresh_token),
                    self._format_auth_cooldown(row),
                    "Codex账号",
                    self._format_auth_load_strategy(row.load_strategy),
                    self._shorten_middle(row.email, 16, 11),
                    self._first_text_delays.get(self._auth_cooldown.key(row), (0, ""))[1],
                    self._format_quota_refresh_countdown(row.quota_refresh_time_5h),
                    row.quota,
                    row.plan_type or "",
                    self._format_reset_credit_countdown(row.refresh_token),
                ),
            )
            self._auth_rows_by_item[item] = row
            if row.refresh_token == selected_credential_id:
                selected_item = item
        for row in relay_rows:
            item = self.auth_tree.insert(
                "",
                "end",
                values=(
                    "★" if self._is_relay_active() and row.credential_id == self._active_credential_id else "",
                    "",
                    "",
                    "中转API",
                    "",
                    self._shorten_middle(row.name, 20, 14),
                    "",
                    "",
                    "",
                    "",
                    "",
                ),
            )
            self._auth_rows_by_item[item] = row
            if row.credential_id == selected_credential_id:
                selected_item = item
        if selected_item:
            self.auth_tree.selection_set(selected_item)
            self.auth_tree.focus(selected_item)
        signature = tuple(
            (
                row.current,
                row.disabled,
                row.load_strategy,
                self._format_auth_load_mark(row, load_refresh_token),
                row.account_id,
                row.email,
                row.note,
                row.last_refresh,
                row.quota_refresh_time_5h,
                row.quota,
                row.plan_type or "",
            )
            for row in auth_rows
        )
        signature += tuple(
            (
                self._is_relay_active() and row.credential_id == self._active_credential_id,
                False,
                CREDENTIAL_TYPE_RELAY_API,
                False,
                row.credential_id,
                row.name,
                row.base_url,
                row.model,
                row.note,
                "",
                "",
            )
            for row in relay_rows
        )
        if update_status and signature != self._last_auth_rows_signature:
            print(f"已刷新 {len(auth_rows) + len(relay_rows)} 个连接配置")
        self._last_auth_rows_signature = signature
        self._refresh_tray_icon_tooltip(auth_rows)
        return len(auth_rows) + len(relay_rows)

    def _scan_codex_installs(self) -> list[CodexInstallRow]:
        if sys.platform == "darwin":
            from app.services.macos_launch import installations
            return [CodexInstallRow(name=name, path=str(binary), display_path=str(display),
                                    size=self._format_size(binary.stat().st_size), version=version)
                    for name, binary, display, version in installations()]
        rows: list[CodexInstallRow] = []
        rows.extend(self._scan_windowsapps_codex())
        rows.extend(self._scan_node_codex())
        return [row for row in rows if self._is_supported_codex_executable(row.path)]

    def _is_supported_codex_executable(self, path: str) -> bool:
        if sys.platform == "darwin":
            normalized_path = path.replace("\\", "/").lower()
            return normalized_path.endswith("/chatgpt.app/contents/macos/chatgpt") or normalized_path.endswith("/codex")
        normalized_path = path.replace("/", "\\")
        return (
            normalized_path.endswith("\\app\\ChatGPT.exe")
            or normalized_path.endswith("\\codex\\codex.exe")
            or normalized_path.endswith("\\Code.exe")
            or normalized_path.endswith("\\code.exe")
        )

    def _scan_windowsapps_codex(self) -> list[CodexInstallRow]:
        base_dir = Path(os.environ.get("ProgramFiles", r"C:\Program Files")) / "WindowsApps"
        if not base_dir.exists():
            return []

        rows: list[CodexInstallRow] = []
        for app_dir in sorted(base_dir.iterdir(), key=lambda p: p.name):
            if not app_dir.is_dir() or not app_dir.name.startswith(("OpenAI.Codex", "OpenAI.ChatGPT")):
                continue
            for exe_path in self._iter_codex_executables(app_dir):
                rows.append(
                    CodexInstallRow(
                        name=self._shorten_name(exe_path.name),
                        path=str(exe_path),
                        display_path=self._shorten_path(str(exe_path)),
                        size=self._format_size(exe_path.stat().st_size),
                        version=self._extract_version(app_dir.name),
                    )
                )
        return rows

    def _scan_node_codex(self) -> list[CodexInstallRow]:
        node_exe = self._locate_node_exe()
        if not node_exe:
            return []

        codex_root = node_exe.parent / "node_modules" / "@openai" / "codex"
        if not codex_root.exists():
            return []

        rows: list[CodexInstallRow] = []
        for exe_path in self._iter_code_executables(codex_root):
            rows.append(
                CodexInstallRow(
                    name=self._shorten_name(exe_path.name),
                    path=str(exe_path),
                    display_path=self._shorten_path(str(exe_path)),
                    size=self._format_size(exe_path.stat().st_size),
                    version="",
                )
            )
        return rows

    def _locate_node_exe(self) -> Path | None:
        located = shutil.which("node.exe") or shutil.which("node")
        if located:
            return Path(located)
        path_value = os.environ.get("PATH", "")
        for raw_dir in path_value.split(os.pathsep):
            if not raw_dir:
                continue
            candidate = Path(raw_dir) / "node.exe"
            if candidate.exists():
                return candidate
        return None

    def _shorten_path(self, path: str, max_length: int = 72) -> str:
        if len(path) <= max_length:
            return path
        parts = Path(path).parts
        if len(parts) >= 4:
            tail = Path(*parts[-4:])
            short = f"...\\{tail}"
            if len(short) <= max_length:
                return short
        if len(parts) >= 3:
            tail = Path(*parts[-3:])
            short = f"...\\{tail}"
            if len(short) <= max_length:
                return short
        keep = max_length - 3
        return f"{path[:keep]}..."

    def _shorten_name(self, name: str, max_length: int = 10) -> str:
        if len(name) <= max_length:
            return name
        stem = Path(name).stem
        suffix = Path(name).suffix
        if len(stem) > 6:
            stem = f"{stem[:4]}..."
        return f"{stem}{suffix}"

    def _shorten_middle(self, text: str, keep_prefix: int = 14, keep_suffix: int = 10) -> str:
        if len(text) <= keep_prefix + keep_suffix + 3:
            return text
        return f"{text[:keep_prefix]}...{text[-keep_suffix:]}"

    def _quota_priority(self, quota: str) -> float:
        percentages = self._quota_percentages(quota)
        if not percentages:
            return -1.0
        return percentages[0]

    def _quota_percentages(self, quota: str) -> list[float]:
        if not quota:
            return []
        values: list[float] = []
        for match in re.finditer(r"(\d+(?:\.\d+)?)%", quota):
            try:
                values.append(float(match.group(1)))
            except ValueError:
                continue
        return values

    def _is_auto_load_quota_usable(self, quota: str) -> bool:
        percentages = self._quota_percentages(quota)
        if not percentages or percentages[0] <= 0:
            return False
        if len(percentages) >= 2 and percentages[1] <= 0:
            return False
        return True

    def _is_quota_warmup_candidate(self, quota: str) -> bool:
        percentages = self._quota_percentages(quota)
        return bool(percentages) and percentages[0] == 100 and all(value > 0 for value in percentages)

    def _format_auth_load_mark(self, row: AuthFileRow, load_refresh_token: str) -> str:
        if self._round_robin_enabled():
            return "●" if row.refresh_token == self._last_model_refresh_token and not row.disabled else ""
        if load_refresh_token:
            if row.refresh_token == load_refresh_token:
                return "●"
            if row.refresh_token == self._last_model_refresh_token:
                return "※"
        return ""

    def _format_auth_load_strategy(self, load_strategy: str) -> str:
        if load_strategy == LoadStrategy.PRIORITY:
            return "优先"
        if load_strategy == LoadStrategy.DISABLED:
            return "禁用"
        return "正常"

    def _is_normal_quota(self, quota: str) -> bool:
        value = quota.strip()
        return bool(value and value not in {"—", QUOTA_REFRESH_FAILED})

    def _last_refresh_sort_key(self, text: str) -> float:
        if not text:
            return 0.0
        try:
            return self._parse_display_datetime(text).timestamp()
        except ValueError:
            return 0.0

    def _build_clean_auth_delete_rows(
        self,
        rows: list[AuthFileRow],
        refreshed_tokens: set[str],
    ) -> list[AuthFileRow]:
        delete_rows_by_token: dict[str, AuthFileRow] = {
            row.refresh_token: row
            for row in rows
            if row.refresh_token and row.refresh_token not in refreshed_tokens
        }
        rows_by_account_id: dict[str, list[AuthFileRow]] = {}
        for row in rows:
            if not row.account_id:
                continue
            rows_by_account_id.setdefault(row.account_id, []).append(row)

        for account_rows in rows_by_account_id.values():
            if len(account_rows) <= 1:
                continue
            normal_rows = [row for row in account_rows if row.refresh_token in refreshed_tokens]
            if not normal_rows:
                continue
            keep_row = max(normal_rows, key=lambda item: (self._last_refresh_sort_key(item.last_refresh), item.refresh_token))
            for row in account_rows:
                if row.refresh_token != keep_row.refresh_token:
                    delete_rows_by_token[row.refresh_token] = row
        return list(delete_rows_by_token.values())

    def _print_clean_auth_plan(
        self,
        rows: list[AuthFileRow],
        refreshed_tokens: set[str],
        delete_rows: list[AuthFileRow],
    ) -> None:
        delete_tokens = {row.refresh_token for row in delete_rows}
        print("[ProxyWindow] 清理授权刷新成功队列:", flush=True)
        for row in rows:
            if row.refresh_token not in refreshed_tokens:
                continue
            print(
                f"  account_id={row.account_id} "
                f"last_refresh={row.last_refresh} quota={row.quota}",
                flush=True,
            )
        print("[ProxyWindow] 清理授权待删除队列:", flush=True)
        if not delete_rows:
            print("  无", flush=True)
            return
        for row in delete_rows:
            print(
                f"  account_id={row.account_id} "
                f"last_refresh={row.last_refresh} quota={row.quota} "
                f"{'current' if row.current else ''} load_strategy={row.load_strategy}",
                flush=True,
            )
        kept_rows = [row for row in rows if row.account_id and row.refresh_token not in delete_tokens]
        print("[ProxyWindow] 清理授权保留队列:", flush=True)
        for row in kept_rows:
            if any(item.account_id == row.account_id for item in delete_rows):
                print(
                    f"  account_id={row.account_id} "
                    f"last_refresh={row.last_refresh} quota={row.quota}",
                    flush=True,
                )

    def _build_clean_auth_confirm_message(self, delete_rows: list[AuthFileRow]) -> str:
        lines = [
            "确认清理无效授权吗？",
            "",
            f"将删除 {len(delete_rows)} 个授权文件：额度刷新失败的授权会被清理；同账户多个授权都有效时，仅保留令牌刷新时间最新的授权。",
            "",
            "待删除:",
        ]
        for row in delete_rows[:12]:
            lines.append(
                f"- {self._shorten_middle(row.account_id, 16, 10)} "
                f"{self._format_last_refresh(row.last_refresh)} "
                f"{self._redact_middle(row.refresh_token)}"
            )
        if len(delete_rows) > 12:
            lines.append(f"... 其余 {len(delete_rows) - 12} 个已打印到日志")
        return "\n".join(lines)

    def _delete_clean_auth_rows(self, delete_rows: list[AuthFileRow]) -> None:
        deleted_tokens: set[str] = set()
        errors: list[str] = []
        for row in delete_rows:
            ok, message = self.auth_sync_service.delete_auth_file(row.refresh_token)
            if ok:
                deleted_tokens.add(row.refresh_token)
                continue
            errors.append(f"{row.refresh_token}: {message}")

        if self._get_auto_load_target_refresh_token() in deleted_tokens:
            self._set_auto_load_target("", "")
        self.auth_usage_service.remove_tokens(deleted_tokens)
        for refresh_token in deleted_tokens:
            self._quota_priority_by_refresh_token.pop(refresh_token, None)
        if self.auto_load_var.get():
            self._recompute_auto_load_target()
        self.refresh_auth_files(update_status=False)

        if errors:
            messagebox.showerror("清理授权失败", "\n".join(errors[:8]))
            return
        messagebox.showinfo("清理授权", f"已清理 {len(deleted_tokens)} 个授权文件。")

    def _format_last_refresh(self, text: str) -> str:
        return self._format_display_datetime(text, "%Y-%m-%d %H:%M")

    def _format_tooltip_time(self, text: str) -> str:
        return self._format_display_datetime(text, "%Y-%m-%d %H:%M:%S")

    def _format_display_datetime(self, text: str, fmt: str) -> str:
        if not text:
            return ""
        try:
            value = self._parse_display_datetime(text)
        except ValueError:
            return text
        return value.strftime(fmt)

    def _parse_display_datetime(self, text: str) -> datetime:
        value = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if value.tzinfo is None:
            return value
        return value.astimezone(_CHINA_TIMEZONE)

    def _redact_middle(self, text: str, keep_prefix: int = 12, keep_suffix: int = 8) -> str:
        if not text:
            return "-"
        if len(text) <= keep_prefix + keep_suffix + 3:
            return text
        return f"{text[:keep_prefix]}...{text[-keep_suffix:]}"

    def _build_auth_tooltip(self, row: AuthFileRow | RelayConfig) -> str:
        if isinstance(row, RelayConfig):
            return "\n".join(
                [
                    f"名称: {row.name}",
                    "来源: 中转API",
                    f"地址: {row.base_url}",
                    f"模型: {row.model or '跟随请求'}",
                    f"API Key: {self._redact_middle(row.api_key, 4, 4)}",
                    f"备注: {row.note or ''}",
                ]
            )
        quota = row.quota or ""
        lines = [
            f"账户ID: {row.account_id or '-'}",
            f"用户ID: {row.user_id or ''}",
            f"邮箱: {row.email or ''}",
            f"备注: {row.note or ''}",
            f"刷新令牌: {row.refresh_token or '-'}",
            f"访问令牌: {row.access_token or ''}",
            f"令牌刷新时间: {self._format_tooltip_time(row.last_refresh)}",
            f"额度刷新时间(5小时): {self._format_tooltip_time(row.quota_refresh_time_5h)}",
            f"额度刷新时间(7天): {self._format_tooltip_time(row.quota_refresh_time_7d)}",
            f"额度(5h/7d): {quota}",
            f"类型: {row.plan_type or ''}",
            f"负载策略: {self._format_auth_load_strategy(row.load_strategy)}",
        ]
        if self._format_auth_load_mark(row, self._get_auto_load_target_refresh_token()) == "※":
            lines.append("※ 最近一次模型请求实际使用此账号")
        lines.append(self._reset_credit_tooltip(row.refresh_token))
        lines.append("额度预热: " + self.quota_warmup_service.status_for(row))
        return "\n".join(lines)

    def _update_token_speed(self, data: dict) -> None:
        if "speed" in data:
            output_speed = float(data.get("speed") or 0)
            self._token_speed_value = output_speed
            self._token_speed_var.set(f"{output_speed:.1f} token/s")
            self._token_speed_updated_at = time.monotonic()
            self._refresh_tray_icon_tooltip()

    def _tick_token_speed(self) -> None:
        if self._closing:
            return
        if time.monotonic() - self._token_speed_updated_at > 3:
            self._token_speed_value = 0.0
            if self._token_speed_var.get() != _IDLE_TOKEN_SPEED_TEXT:
                self._token_speed_var.set(_IDLE_TOKEN_SPEED_TEXT)
                self._refresh_tray_icon_tooltip()
        self._token_history_service.record(self._token_speed_value)
        self.root.after(1000, self._tick_token_speed)

    def _show_token_history(self) -> None:
        self._hide_tooltip()
        if self._token_history_window is not None and self._token_history_window.window.winfo_exists():
            self._token_history_window.show()
            return
        self._token_history_window = TokenHistoryWindow(self.root, self._token_history_service)

    def _on_tree_motion(self, event: tk.Event) -> None:
        row_id = self.tree.identify_row(event.y)
        column = self.tree.identify_column(event.x)
        if not row_id:
            self.tree.configure(cursor="")
            self._hide_tooltip()
            return
        row = self._rows_by_item.get(row_id)
        if not row:
            self.tree.configure(cursor="")
            self._hide_tooltip()
            return
        if column == "#5":
            self.tree.configure(cursor="hand2")
            self._show_tooltip(event.x_root, event.y_root, "启动")
            return
        if column in {"#1", "#2", "#3", "#4"}:
            self.tree.configure(cursor="")
            self._show_tooltip(event.x_root, event.y_root, row.path if column == "#2" else row.name)
            return
        self.tree.configure(cursor="")
        self._hide_tooltip()

    def _on_auth_tree_motion(self, event: tk.Event) -> None:
        row_id = self.auth_tree.identify_row(event.y)
        if not row_id:
            self.auth_tree.configure(cursor="")
            self._hide_tooltip()
            return
        row = self._auth_rows_by_item.get(row_id)
        if not row:
            self.auth_tree.configure(cursor="")
            self._hide_tooltip()
            return
        self.auth_tree.configure(cursor="")
        self._show_tooltip(event.x_root, event.y_root, self._build_auth_tooltip(row))

    def _on_auth_tree_double_click(self, event: tk.Event) -> None:
        row_id = self.auth_tree.identify_row(event.y)
        if not row_id:
            return
        row = self._auth_rows_by_item.get(row_id)
        if not row:
            return
        self._activate_auth_row(row)

    def _format_reset_credit_countdown(self, refresh_token: str) -> str:
        state = self.auth_reset_credit_service.item_for(refresh_token)
        if state is None or state.info is None or state.info.available_count <= 0:
            return ""
        now = time.time()
        expires_at = next((instant for instant in state.info.expiry_timestamps if instant > now), None)
        if expires_at is None:
            return ""
        return self._format_countdown(expires_at, now)

    def _format_quota_refresh_countdown(self, refresh_time: str) -> str:
        if not refresh_time:
            return ""
        try:
            reset_at = datetime.fromisoformat(refresh_time.replace("Z", "+00:00"))
            if reset_at.tzinfo is None:
                reset_at = reset_at.replace(tzinfo=_CHINA_TIMEZONE)
            return self._format_countdown(reset_at.timestamp())
        except (ValueError, OverflowError):
            return ""

    @staticmethod
    def _format_countdown(target_at: float, now: float | None = None) -> str:
        if now is None:
            now = time.time()
        remaining = max(0, int(target_at - now + 0.999))
        days, remainder = divmod(remaining, 86400)
        hours, remainder = divmod(remainder, 3600)
        minutes, seconds = divmod(remainder, 60)
        return f"{days:02d}:{hours:02d}:{minutes:02d}:{seconds:02d}"

    def _refresh_reset_credit_display(self) -> None:
        self._refresh_reset_credit_menu()
        self._update_reset_credit_countdowns()

    def _update_reset_credit_countdowns(self) -> None:
        for item, row in self._auth_rows_by_item.items():
            if isinstance(row, RelayConfig):
                continue
            quota_value = self._format_quota_refresh_countdown(row.quota_refresh_time_5h)
            if self.auth_tree.set(item, "quotaRefreshTime") != quota_value:
                self.auth_tree.set(item, "quotaRefreshTime", quota_value)
            value = self._format_reset_credit_countdown(row.refresh_token)
            if self.auth_tree.set(item, "resetCreditExpiry") != value:
                self.auth_tree.set(item, "resetCreditExpiry", value)

    def _tick_reset_credit_countdown(self) -> None:
        if self._closing:
            return
        self._update_reset_credit_countdowns()
        expired = False
        for item, row in list(self._auth_rows_by_item.items()):
            if isinstance(row, AuthFileRow):
                value = self._format_auth_cooldown(row)
                expired = expired or bool(self.auth_tree.set(item, "cooldown") and not value)
                self.auth_tree.set(item, "cooldown", value)
        if expired:
            self._recompute_auto_load_target()
        self.root.after(1000, self._tick_reset_credit_countdown)

    def _format_auth_cooldown(self, row):
        seconds = self._load_cooldown_remaining(row)
        return f"{seconds}秒" if seconds else ""

    def _on_auth_rate_limit_miss(self, access_token):
        for row in self._auth_rows_by_item.values():
            if isinstance(row, AuthFileRow) and row.access_token == access_token:
                self._auth_cooldown.miss(self._auth_cooldown.key(row))
                break

    def _on_first_text_timeout_toggled(self) -> None:
        self._first_text_timeout_enabled = self.first_text_timeout_var.get()
        if not self._first_text_timeout_enabled:
            self._first_text_disabled_at = time.monotonic()
        self._persist_config()

    def _set_first_text_delay(self, key, stamp, value, seconds=None):
        if stamp < self._first_text_delays.get(key, (0, ""))[0]:
            return
        self._first_text_delays[key] = (stamp, value, seconds)
        for item, row in self._auth_rows_by_item.items():
            if isinstance(row, AuthFileRow) and self._auth_cooldown.key(row) == key:
                self.auth_tree.set(item, "firstTextDelay", value)

    def _on_first_text_delay(self, token, stamp, seconds):
        if not math.isfinite(stamp) or not math.isfinite(seconds) or seconds < 0:
            return
        row = next((row for row in self._auth_rows_by_item.values()
                    if isinstance(row, AuthFileRow) and row.access_token == token), None)
        if row is not None:
            self._set_first_text_delay(self._auth_cooldown.key(row), stamp, f"{seconds:.2f} 秒", seconds)

    def _reply_progress_backup(self, peer, token, phase="early", *failed):
        with peer:
            row = self._find_progress_backup(token, phase, failed)
            payload = {"access_token": row.access_token, "account_id": row.account_id} if row else {}
            try:
                peer.sendall((json.dumps(payload) + "\n").encode("utf-8"))
            except OSError:
                pass

    def _find_progress_backup(self, token, phase="early", failed=()):
        if not self._first_text_timeout_enabled or not self._get_auto_load_target_access_token():
            return None
        now = time.monotonic()
        rows = self.auth_sync_service.list_auth_rows()
        source = next((row for row in rows if row.access_token == token), None)
        if source is None:
            return None
        source_key = self._auth_cooldown.key(source)
        candidates = []
        for row in rows:
            key = self._auth_cooldown.key(row)
            if (key == source_key or not row.access_token or row.disabled
                    or sha256((row.account_id or row.access_token).encode()).hexdigest() in failed
                    or not self._is_auto_load_quota_usable(row.quota) or self._auth_cooldown.remaining(key)):
                continue
            stamp, _display, seconds = self._first_text_delays.get(key, (0, "", None))
            recently_fast = seconds is not None and seconds < FIRST_TEXT_TIMEOUT_SECONDS and 0 <= now - stamp <= 300
            if recently_fast or phase == "hard":
                candidates.append((recently_fast, row))
        best = max(candidates, key=lambda item: (
            item[0], item[1].load_strategy == LoadStrategy.PRIORITY,
            self._quota_priority(item[1].quota), item[1].refresh_token,
        ), default=None)
        return best[1] if best else None

    def _reply_first_text_timeout(self, peer, token, stamp, phase, started_at):
        with peer:
            ack = self._on_first_text_timeout(token, stamp, phase, started_at)
            try:
                peer.sendall((ack + "\n").encode("utf-8"))
            except OSError:
                pass

    def _on_first_text_timeout(self, token, stamp, phase="text", started_at=None):
        started_at = stamp if started_at is None else started_at
        if (not self._first_text_timeout_enabled or self._round_robin_enabled() or not math.isfinite(stamp)
                or not math.isfinite(started_at) or started_at > stamp
                or started_at < getattr(self, "_first_text_disabled_at", 0.0)
                or phase != "text" or self._is_relay_active()):
            return PROXY_ACK_NO
        row = next((row for row in self.auth_sync_service.list_auth_rows() if row.access_token == token), None)
        if row is None:
            return PROXY_ACK_NO
        key = self._auth_cooldown.key(row)
        reason = "首字超时"
        seconds = self._auth_cooldown.hit_timeout(key, started_at)
        if seconds is None:
            print(f"[AutoLoad] {reason}: account_id={row.account_id} 已计入该轮冷却", flush=True)
            # 同一轮冷却只加罚一次，仍允许代理结束另一条已超时且可独立关闭的连接。
            target = self._get_auto_load_target_access_token()
            if self._auth_cooldown.remaining(key) and target and target != token:
                return PROXY_ACK_YES
            return PROXY_ACK_OK
        self._set_first_text_delay(key, stamp, "超时")
        print(f"[AutoLoad] {reason}: account_id={row.account_id} 冷却={seconds}秒", flush=True)
        with self._auto_load_lock:
            if self._proxy_kill_pending_reason == ProxyKillReason.TOKEN_MISMATCH:
                self._clear_proxy_kill_pending_locked()
        self._recompute_auto_load_target(targeted_timeout=True)
        for item, visible in self._auth_rows_by_item.items():
            if isinstance(visible, AuthFileRow) and self._auth_cooldown.key(visible) == key:
                self.auth_tree.set(item, "cooldown", self._format_auth_cooldown(visible))
        target = self._get_auto_load_target_access_token()
        return PROXY_ACK_YES if target and target != token else PROXY_ACK_OK

    def _load_cooldown_remaining(self, row):
        remaining = self._auth_cooldown.upstream_remaining if self._round_robin_enabled() else self._auth_cooldown.remaining
        return remaining(self._auth_cooldown.key(row))

    def _can_resume_paused_goal(self):
        if not self._round_robin_enabled():
            return True
        return bool(self._round_robin_rows(self.auth_sync_service.list_auth_rows()))

    def _on_autoload_no_candidates(self, thread_id, turn_id):
        self.quota_recovery_service.check_rate_limit(
            thread_id, turn_id, self._app_server_mqtt.request, self.root.after, self._post_ui,
            has_candidate=self._can_resume_paused_goal,
        )

    def _on_auth_rate_limit(self, access_token, thread_id="", turn_id="", cause=""):
        rows = self.auth_sync_service.list_auth_rows()
        row = next((row for row in rows if row.access_token == access_token), None)
        if row is None:
            return
        key = self._auth_cooldown.key(row)
        cause, _, retry_after = cause.partition(":")
        if self._round_robin_enabled():
            if cause != "capacity":
                self._auth_cooldown.hold_upstream(key, int(retry_after) if retry_after else 60)
            seconds = self._auth_cooldown.upstream_remaining(key)
        else:
            seconds = self._auth_cooldown.hit(key, upstream=cause != "capacity")
        reason = {"capacity": "模型容量不足", "http_429": "上游 HTTP 429"}.get(cause, "上游限流")
        print(f"[AutoLoad] 账号限流: account_id={row.account_id} 冷却={seconds}秒 原因={reason}", flush=True)
        self._recompute_auto_load_target()
        self.refresh_auth_files(update_status=False)
        if thread_id and turn_id:
            self.quota_recovery_service.check_rate_limit(
                thread_id, turn_id, self._app_server_mqtt.request, self.root.after, self._post_ui,
            )
            self._recover_after_load_switch(access_token, thread_id, turn_id, stalled=cause == "capacity")

    def _recover_after_load_switch(self, access_token, thread_id, turn_id, *, stalled=False):
        rows = self.auth_sync_service.list_auth_rows()
        source = next((row for row in rows if row.access_token == access_token), None)
        if source is None:
            self._log_quota_recovery(f"自动恢复已停止：无法确认原账号，轮次 {turn_id}", thread_id)
            return
        excluded = frozenset({self._auth_cooldown.key(source)}) if self._round_robin_enabled() else frozenset()

        def has_backup():
            target = self._get_auto_load_target_access_token()
            return not self._closing and any(
                target == row.access_token and bool(target)
                and self._auth_cooldown.key(row) not in excluded
                and not self._load_cooldown_remaining(row)
                for row in rows
            )

        def prepare_backup(failed_accounts):
            nonlocal excluded
            excluded = excluded | failed_accounts
            if not has_backup():
                self._recompute_auto_load_target(targeted_timeout=True, excluded_accounts=excluded)
            if not has_backup():
                return False
            target = self._get_auto_load_target_access_token()
            self._log_quota_recovery(
                f"轮次 {turn_id} 原账号 {sha256(access_token.encode()).hexdigest()[:12]}，"
                f"备选账号 {sha256(target.encode()).hexdigest()[:12]}", thread_id,
            )
            return True

        def request(method, params, **kwargs):
            if method == "turn/start" and self._round_robin_enabled():
                with self._auto_load_lock:
                    now = time.monotonic()
                    self._round_robin_recovery = {thread: recovery for thread, recovery
                                                  in self._round_robin_recovery.items() if recovery[2] > now}
                    accounts = sorted(sha256(account.encode()).hexdigest() for account in excluded)
                    self._round_robin_recovery[thread_id] = (turn_id, accounts, now + 30)
            return self._app_server_mqtt.request(method, params, **kwargs)

        self.quota_recovery_service.recover_load_switch(
            thread_id, turn_id, request, self.root.after, self._post_ui,
            has_backup, stalled=stalled, failed_account=self._auth_cooldown.key(source), prepare_backup=prepare_backup,
        )

    def _refresh_reset_credit_menu(self) -> None:
        if self._auth_menu is None:
            return
        row = self._get_selected_auth_row()
        enabled = isinstance(row, AuthFileRow) and not self._reset_credit_busy
        self._auth_menu.entryconfigure("使用重置卡", state=tk.NORMAL if enabled else tk.DISABLED)

    def _reset_credit_tooltip(self, refresh_token: str) -> str:
        state = self.auth_reset_credit_service.item_for(refresh_token)
        if state is None:
            return "重置卡：查询中"
        if state.info is None:
            return "重置卡：查询失败"
        label = f"重置卡：({state.info.available_count})"
        if state.info.expiry_times:
            label += " " + ", ".join(state.info.expiry_times)
        if state.failed:
            label += "（刷新失败，上次结果）"
        return label

    def _use_selected_reset_credit(self) -> None:
        row = self._get_selected_auth_row()
        if not isinstance(row, AuthFileRow) or self._reset_credit_busy:
            return
        self._reset_credit_busy = True
        self._refresh_reset_credit_menu()
        self._hide_tooltip()

        def prepare() -> None:
            try:
                credit = self.auth_reset_credit_service.prepare_use(row)
            except Exception as exc:
                self._post_ui(lambda message=str(exc): self._finish_reset_credit_use("", message))
                return
            self._post_ui(lambda: self._confirm_reset_credit_use(row, credit))

        Thread(target=prepare, daemon=True, name="prepare-reset-credit").start()

    def _confirm_reset_credit_use(self, row, credit) -> None:
        if credit.expires_at is None:
            expiry = "无过期时间"
        else:
            remaining = max(0, int(credit.expires_at - time.time()))
            if remaining <= 0:
                self._finish_reset_credit_use("", "该重置卡已到期，请重新查询")
                return
            days, remainder = divmod(remaining, 86400)
            hours, remainder = divmod(remainder, 3600)
            minutes, seconds = divmod(remainder, 60)
            expiry_at = datetime.fromtimestamp(credit.expires_at, _CHINA_TIMEZONE).strftime("%Y-%m-%d %H:%M")
            expiry = f"约 {days}天 {hours}小时 {minutes}分 {seconds}秒后到期\n过期时间：{expiry_at}（北京时间）"
        confirmed = messagebox.askyesno(
            "使用重置卡",
            f"账户：{row.email or row.account_id}\n将优先使用最早到期的一张有效重置卡。\n{expiry}\n\n确认使用吗？",
            parent=self.root, default="no",
        )
        if not confirmed:
            self._reset_credit_busy = False
            self._refresh_reset_credit_menu()
            return
        redeem_request_id = str(uuid4())

        def consume() -> None:
            try:
                code = self.auth_reset_credit_service.use_credit(row, credit.credit_id, redeem_request_id)
                error = ""
            except Exception as exc:
                code, error = "", f"请求未能确认成功，请查看最新重置卡数量和额度后再操作。\n{exc}"
            self._post_ui(lambda value=code, message=error: self._finish_reset_credit_use(value, message))

        Thread(target=consume, daemon=True, name="consume-reset-credit").start()

    def _finish_reset_credit_use(self, code: str, error: str = "") -> None:
        self._reset_credit_busy = False
        self._refresh_reset_credit_display()
        self.auth_usage_service.request_refresh()
        if error:
            messagebox.showerror("使用重置卡失败", error, parent=self.root)
            return
        messages = {
            ResetCreditResult.RESET: "重置卡已使用，正在刷新额度。",
            ResetCreditResult.ALREADY_REDEEMED: "本次使用请求已完成，正在刷新额度。",
            ResetCreditResult.NOTHING_TO_RESET: "当前没有可重置的额度窗口。",
            ResetCreditResult.NO_CREDIT: "该账户已没有可用重置卡。",
        }
        messagebox.showinfo("使用重置卡", messages.get(code, "使用结果未知，请刷新后查看。"), parent=self.root)

    def _on_auth_tree_right_click(self, event: tk.Event) -> None:
        row_id = self.auth_tree.identify_row(event.y)
        if not row_id:
            return
        row = self._auth_rows_by_item.get(row_id)
        if not row or self._auth_menu is None:
            return
        self.auth_tree.selection_set(row_id)
        self.auth_tree.focus(row_id)
        self._refresh_reset_credit_menu()
        is_relay = isinstance(row, RelayConfig)
        self._auth_menu.entryconfigure(2, state=tk.NORMAL)
        self._auth_menu.entryconfigure(3, state=tk.NORMAL if is_relay else tk.DISABLED)
        self._auth_menu.entryconfigure(4, state=tk.DISABLED if is_relay else tk.NORMAL)
        self._auth_menu.entryconfigure("登录凭据", state=tk.DISABLED if is_relay else tk.NORMAL)
        self._auth_menu.entryconfigure("更新此账号授权", state=tk.DISABLED if is_relay else tk.NORMAL)
        self._auth_menu.entryconfigure("取消授权登录", state=tk.NORMAL if self._auth_login_busy else tk.DISABLED)
        if not is_relay:
            self._auth_load_strategy_var.set(row.load_strategy)
        try:
            self._auth_menu.tk_popup(event.x_root, event.y_root)
        finally:
            self._auth_menu.grab_release()

    def _on_auth_tree_delete_key(self, _event: tk.Event) -> str:
        self._delete_selected_auth_row()
        return "break"

    def _activate_selected_auth_row(self) -> None:
        row = self._get_selected_auth_row()
        if row is not None:
            self._activate_auth_row(row)

    def _delete_selected_auth_row(self) -> None:
        row = self._get_selected_auth_row()
        if row is not None:
            self._delete_auth_row(row)

    def _set_selected_auth_load_strategy(self, load_strategy: str) -> None:
        row = self._get_selected_auth_row()
        if isinstance(row, AuthFileRow):
            self._set_auth_row_load_strategy(row, load_strategy)

    def _edit_selected_auth_note(self) -> None:
        row = self._get_selected_auth_row()
        if row is None:
            return
        if isinstance(row, RelayConfig):
            self._edit_relay_config(row)
            return
        note = self._ask_auth_note(row.note)
        if note is None:
            return
        ok, message = self.auth_sync_service.set_auth_note(row.refresh_token, note)
        if not ok:
            messagebox.showerror("更新备注失败", message)
            return
        self.refresh_auth_files()

    def _edit_selected_login_credentials(self) -> None:
        row = self._get_selected_auth_row()
        if not isinstance(row, AuthFileRow):
            return
        credentials = LoginCredentials.from_dict(self.auth_sync_service.get_login_credentials(row.refresh_token))
        if not credentials.email:
            credentials.email = row.email
        edit_login_credentials(
            self.root, credentials,
            lambda value: self.auth_sync_service.set_login_credentials(
                row.refresh_token, value.email, value.password, value.totp_secret,
            ),
        )

    def _ask_auth_note(self, initial_note: str) -> str | None:
        dialog = tk.Toplevel(self.root)
        dialog.title("备注")
        dialog.transient(self.root)
        dialog.resizable(False, False)

        result: dict[str, str | None] = {"value": None}

        body = ttk.Frame(dialog, padding=12)
        body.pack(fill="both", expand=True)
        ttk.Label(body, text="备注（留空清除）").pack(anchor="w")

        text = ttk.Entry(body, width=64)
        text.pack(fill="x", pady=(6, 10))
        if initial_note:
            text.insert(0, self._normalize_auth_note(initial_note))

        buttons = ttk.Frame(body)
        buttons.pack(fill="x")

        def save() -> None:
            result["value"] = self._normalize_auth_note(text.get())
            dialog.destroy()

        def cancel() -> None:
            dialog.destroy()

        ttk.Button(buttons, text="保存", command=save).pack(side="right")
        ttk.Button(buttons, text="取消", command=cancel).pack(side="right", padx=(0, 8))
        dialog.bind("<Escape>", lambda _event: cancel())
        dialog.bind("<Return>", lambda _event: save())
        dialog.protocol("WM_DELETE_WINDOW", cancel)
        dialog.update_idletasks()
        self._center_child_window_to_content(dialog)
        dialog.grab_set()
        text.focus_set()
        text.selection_range(0, "end")
        self.root.wait_window(dialog)
        return result["value"]

    def _normalize_auth_note(self, note: str) -> str:
        return " ".join(note.split())

    def _center_child_window_to_content(self, window: tk.Toplevel) -> None:
        self.root.update_idletasks()
        width = window.winfo_width()
        height = window.winfo_height()
        root_x = self.root.winfo_rootx()
        root_y = self.root.winfo_rooty()
        root_width = self.root.winfo_width()
        root_height = self.root.winfo_height()
        x = root_x + max((root_width - width) // 2, 0)
        y = root_y + max((root_height - height) // 2, 0)
        window.geometry(f"+{x}+{y}")

    def _get_selected_auth_row(self) -> AuthFileRow | RelayConfig | None:
        selection = self.auth_tree.selection()
        if not selection:
            return None
        return self._auth_rows_by_item.get(selection[0])

    def _activate_auth_row(self, row: AuthFileRow | RelayConfig) -> None:
        if isinstance(row, RelayConfig):
            if not messagebox.askyesno(
                "切换中转站",
                f"确认切换到该中转站吗？\n\n名称: {row.name}\n地址: {row.base_url}",
            ):
                return
            try:
                self.auth_sync_service.sync_now()
            except Exception as exc:
                messagebox.showerror("切换中转站失败", f"保存当前官方授权失败：{exc}")
                return
            ok, message, result = self.codex_local_config_service.activate_relay(
                row,
                previous_model_provider_line=self._relay_previous_model_provider_line,
                already_relay=self._is_relay_active(),
            )
            if not ok or result is None:
                messagebox.showerror("切换中转站失败", message)
                return
            self.auth_sync_service.invalidate_cached_state()
            self._relay_previous_model_provider_line = result.previous_model_provider_line
            self._active_credential_type = CREDENTIAL_TYPE_RELAY_API
            self._active_credential_id = row.credential_id
            self._set_auto_load_target("", "")
            self._clear_proxy_kill_pending()
            self._refresh_credential_mode_state()
            self._persist_config()
            self.refresh_auth_files()
            self._ask_restart_codex_after_switch()
            return
        if self._auth_switch_running:
            return
        if not messagebox.askyesno("切换授权文件", f"确认切换到该授权文件吗？\n\n账户ID: {row.account_id}\n刷新令牌: {row.refresh_token}"):
            return
        if not self._refresh_config():
            return
        self._auth_switch_running = True
        if self._auth_menu is not None:
            self._auth_menu.entryconfig("切换", state=tk.DISABLED)
        Thread(target=self._activate_auth_row_worker, args=(row,), daemon=True).start()

    def _activate_auth_row_worker(self, row: AuthFileRow) -> None:
        error = ""
        try:
            ok, message = self.auth_sync_service.activate_auth_file(row.refresh_token)
            if not ok:
                raise RuntimeError(message)
        except Exception as exc:
            error = str(exc)
        try:
            self._post_ui(
                lambda message=error: self._finish_activate_auth_row(row, message)
            )
        except tk.TclError:
            pass

    def _finish_activate_auth_row(self, row: AuthFileRow, error: str) -> None:
        self._auth_switch_running = False
        if self._auth_menu is not None:
            self._auth_menu.entryconfig("切换", state=tk.NORMAL)
        if error:
            messagebox.showerror("切换失败", f"切换授权失败：{error}")
            self.refresh_auth_files()
            return
        ok, message = self.codex_local_config_service.restore_official_config(
            self._relay_previous_model_provider_line
        )
        if not ok:
            current_relay = self.relay_config_service.get_relay(self._active_credential_id)
            if current_relay is not None:
                self.codex_local_config_service.activate_relay(
                    current_relay,
                    previous_model_provider_line=self._relay_previous_model_provider_line,
                    already_relay=True,
                )
            messagebox.showerror("切换失败", f"恢复 Codex 官方配置失败：{message}")
            return
        self._active_credential_type = CREDENTIAL_TYPE_CODEX_AUTH
        self._active_credential_id = row.refresh_token
        self._relay_previous_model_provider_line = ""
        self._refresh_credential_mode_state()
        self._persist_config()
        if self.auto_load_var.get():
            self._recompute_auto_load_target()
        self.refresh_auth_files()
        self._ask_restart_codex_after_switch()

    def _ask_restart_codex_after_switch(self) -> None:
        if self._timezone_launch_busy or not messagebox.askyesno(
            "重启 Codex", "切换已完成，是否结束正在运行的 ChatGPT / Codex 进程并重新启动？",
        ):
            return
        rows = list(self._rows_by_item.values())
        launch_row = next(
            (row for row in rows if Path(row.path).name in {"Codex", "ChatGPT"} or Path(row.path).name.lower() == "chatgpt.exe"),
            None,
        )
        if launch_row is None:
            launch_row = self._get_default_codex_launch_row()
        if launch_row is None or not Path(launch_row.path).exists():
            messagebox.showerror("重启失败", "未找到可启动的 Codex 安装。")
            return

        self._timezone_launch_cancel = cancel = Event()
        self._timezone_launch_busy = True
        self._set_timezone_launch_busy(True)
        previous_status = self._service_status_var.get()
        self._service_status_var.set("正在等待旧的 ChatGPT / Codex 进程退出…")

        def finish(errors: list[str]) -> None:
            if self._closing or cancel.is_set():
                return
            self._timezone_launch_busy = False
            self._set_timezone_launch_busy(False)
            if errors:
                self._service_status_var.set("Codex 重启失败")
                messagebox.showerror("结束进程失败", "\n".join(errors))
                return
            self._service_status_var.set(previous_status)
            self._launch_codex(launch_row)

        def worker() -> None:
            try:
                process_rows = self._list_codex_process_rows()
                if cancel.is_set():
                    return
                errors = self._stop_codex_process_rows(process_rows, wait_for_exit=True)
            except (OSError, psutil.Error) as exc:
                errors = [str(exc)]
            self._post_ui(lambda: finish(errors))

        Thread(target=worker, daemon=True).start()

    def _edit_selected_relay(self) -> None:
        row = self._get_selected_auth_row()
        if isinstance(row, RelayConfig):
            self._edit_relay_config(row)

    def _add_relay_config(self) -> None:
        self._show_relay_dialog(None)

    def _edit_relay_config(self, relay: RelayConfig) -> None:
        self._show_relay_dialog(relay)

    def _show_relay_dialog(self, relay: RelayConfig | None) -> None:
        dialog = tk.Toplevel(self.root)
        dialog.title("编辑中转站" if relay is not None else "添加中转站")
        dialog.transient(self.root)
        dialog.resizable(False, False)
        body = ttk.Frame(dialog, padding=12)
        body.pack(fill="both", expand=True)
        fields = (
            ("名称", relay.name if relay is not None else "", False),
            ("中转地址", relay.base_url if relay is not None else "", False),
            ("API Key（编辑时留空表示不修改）", "", True),
            ("模型（可选）", relay.model if relay is not None else "", False),
            ("备注（可选）", relay.note if relay is not None else "", False),
        )
        entries: list[ttk.Entry] = []
        for index, (label, value, secret) in enumerate(fields):
            ttk.Label(body, text=label).grid(row=index, column=0, sticky="w", pady=4)
            entry = ttk.Entry(body, width=62, show="*" if secret else "")
            entry.grid(row=index, column=1, sticky="ew", padx=(10, 0), pady=4)
            if value:
                entry.insert(0, value)
            entries.append(entry)
        buttons = ttk.Frame(body)
        buttons.grid(row=len(fields), column=0, columnspan=2, sticky="e", pady=(12, 0))

        def save() -> None:
            ok, message, saved = self.relay_config_service.save_relay(
                relay.credential_id if relay is not None else "",
                entries[0].get(),
                entries[1].get(),
                entries[2].get(),
                entries[3].get(),
                entries[4].get(),
            )
            if not ok or saved is None:
                messagebox.showerror("保存中转站失败", message, parent=dialog)
                return
            if relay is not None and self._is_relay_active() and relay.credential_id == self._active_credential_id:
                switched, switch_message, result = self.codex_local_config_service.activate_relay(
                    saved,
                    previous_model_provider_line=self._relay_previous_model_provider_line,
                    already_relay=True,
                )
                if not switched or result is None:
                    messagebox.showerror("更新当前中转站失败", switch_message, parent=dialog)
                    return
                self._relay_previous_model_provider_line = result.previous_model_provider_line
                self.auth_sync_service.invalidate_cached_state()
                self._persist_config()
            dialog.destroy()
            self.refresh_auth_files()

        ttk.Button(buttons, text="保存", command=save).pack(side="right")
        ttk.Button(buttons, text="取消", command=dialog.destroy).pack(side="right", padx=(0, 8))
        dialog.bind("<Escape>", lambda _event: dialog.destroy())
        dialog.protocol("WM_DELETE_WINDOW", dialog.destroy)
        dialog.update_idletasks()
        self._center_child_window_to_content(dialog)
        dialog.grab_set()
        entries[0].focus_set()

    def _delete_auth_row(self, row: AuthFileRow | RelayConfig) -> None:
        if isinstance(row, RelayConfig):
            message = f"确认删除该中转站吗？\n\n名称: {row.name}\n地址: {row.base_url}"
            if row.credential_id == self._active_credential_id and self._is_relay_active():
                messagebox.showinfo("无法删除", "该中转站当前正在使用，请先切换到一个官方账号。")
                return
            if not messagebox.askyesno("删除中转站", message):
                return
            ok, error = self.relay_config_service.delete_relay(row.credential_id)
            if not ok:
                messagebox.showerror("删除失败", error)
                return
            self.refresh_auth_files()
            return
        if not messagebox.askyesno("删除授权文件", f"确认删除该授权文件吗？\n\n账户ID: {row.account_id}\n刷新令牌: {row.refresh_token}"):
            return
        ok, message = self.auth_sync_service.delete_auth_file(row.refresh_token)
        if not ok:
            messagebox.showerror("删除失败", message)
            return
        if row.refresh_token == self._get_auto_load_target_refresh_token():
            self._set_auto_load_target("", "")
            if self.auto_load_var.get():
                self._recompute_auto_load_target()
        self.refresh_auth_files()

    def _set_auth_row_load_strategy(self, row: AuthFileRow, load_strategy: str) -> None:
        ok, message = self.auth_sync_service.set_auth_load_strategy(row.refresh_token, load_strategy)
        if not ok:
            messagebox.showerror("更新负载策略失败", message)
            return
        if load_strategy == LoadStrategy.DISABLED and row.refresh_token == self._get_auto_load_target_refresh_token():
            self._set_auto_load_target("", "")
            self._clear_proxy_kill_pending()
        if self.auto_load_var.get():
            self._recompute_auto_load_target()
        self.refresh_auth_files()

    def _show_tooltip(self, x: int, y: int, text: str) -> None:
        if self._tooltip is None:
            self._tooltip = tk.Toplevel(self.root)
            self._tooltip.overrideredirect(True)
            self._tooltip.attributes("-topmost", True)
            self._tooltip_label = ttk.Label(
                self._tooltip,
                text=text,
                padding=(8, 4),
                relief="solid",
                justify="left",
                anchor="w",
            )
            self._tooltip_label.pack()
        else:
            assert self._tooltip_label is not None
            self._tooltip_label.config(text=text)
        self._tooltip.geometry(f"+{x + 12}+{y + 12}")
        self._tooltip.deiconify()

    def _hide_tooltip(self) -> None:
        if self._tooltip is not None:
            self._tooltip.withdraw()

    def _bind_widget_tooltip(self, widget: tk.Widget, text: str) -> None:
        widget.bind("<Enter>", lambda event: self._show_tooltip(event.x_root, event.y_root, text))
        widget.bind("<Motion>", lambda event: self._show_tooltip(event.x_root, event.y_root, text))
        widget.bind("<Leave>", lambda _event: self._hide_tooltip())

    def _schedule_refresh_launch_buttons(self) -> None:
        if self._refresh_launch_buttons_after_id is not None:
            try:
                self.root.after_cancel(self._refresh_launch_buttons_after_id)
            except tk.TclError:
                pass
        try:
            self._refresh_launch_buttons_after_id = self.root.after_idle(self._refresh_launch_buttons)
        except tk.TclError:
            self._refresh_launch_buttons_after_id = None

    def _on_tree_click(self, event: tk.Event) -> None:
        self.tree.selection_remove(self.tree.selection())
        region = self.tree.identify_region(event.x, event.y)
        if region != "cell":
            return
        row_id = self.tree.identify_row(event.y)
        column = self.tree.identify_column(event.x)
        if not row_id or column != "#5":
            return
        row = self._rows_by_item.get(row_id)
        if not row:
            return
        self._launch_codex(row)

    def _destroy_launch_buttons(self) -> None:
        if self._refresh_launch_buttons_after_id is not None:
            try:
                self.root.after_cancel(self._refresh_launch_buttons_after_id)
            except tk.TclError:
                pass
            self._refresh_launch_buttons_after_id = None
        for button in self._launch_buttons.values():
            button.destroy()
        self._launch_buttons.clear()

    def _refresh_launch_buttons(self) -> None:
        self._refresh_launch_buttons_after_id = None
        if self._install_tree_wrap is None or not hasattr(self, "tree"):
            return
        try:
            self.tree.update_idletasks()
        except tk.TclError:
            return

        current_items = set(self.tree.get_children())
        stale_items = set(self._launch_buttons) - current_items
        for item in stale_items:
            self._launch_buttons.pop(item).destroy()

        tree_x = self.tree.winfo_x()
        tree_y = self.tree.winfo_y()
        for item in self.tree.get_children():
            row = self._rows_by_item.get(item)
            if row is None:
                continue
            button = self._launch_buttons.get(item)
            if button is None:
                button = ttk.Button(
                    self._install_tree_wrap,
                    text="启动",
                    command=lambda launch_row=row: self._launch_codex(launch_row),
                )
                self._launch_buttons[item] = button
            button.config(state=tk.DISABLED if self._timezone_launch_busy else tk.NORMAL)
            bbox = self.tree.bbox(item, "action")
            if not bbox:
                button.place_forget()
                continue
            x, y, width, height = bbox
            button_width = min(56, max(width - 8, 36))
            button_height = min(24, max(height - 6, 20))
            button.place(
                x=tree_x + x + max((width - button_width) // 2, 0),
                y=tree_y + y + max((height - button_height) // 2, 0),
                width=button_width,
                height=button_height,
            )

    def _launch_codex(self, row: CodexInstallRow, *, automatic: bool = False) -> None:
        if self._timezone_launch_busy:
            return
        if automatic and not (self.service.process and self.service.process.poll() is None):
            self._service_status_var.set("代理未运行，已取消自动启动 Codex")
            return
        if automatic and not Path(row.path).exists():
            self._service_status_var.set(f"自动启动失败：找不到文件 {row.path}")
            return
        if self._is_relay_active() or (not self.timezone_override_var.get() and not self.language_override_var.get()):
            if self._timezone_proxies:
                if not self._is_relay_active():
                    messagebox.showwarning("需要重新启动", "请完全退出已启用覆盖的实例并停止服务器，再启动新的实例。")
                    return
                self._stop_timezone_proxies()
            if self._confirm_codex_relaunch(automatic=automatic):
                try:
                    self._launch_codex_process(row)
                except OSError as exc:
                    messagebox.showerror("启动失败", str(exc))
            return
        try:
            timezone_name = validate_timezone(self.timezone_name_var.get()) if self.timezone_override_var.get() else None
        except (ValueError, KeyError):
            messagebox.showerror("时区无效", "请输入有效的 IANA 时区，例如 Asia/Tokyo。")
            return
        try:
            language_name = validate_language(self.language_name_var.get()) if self.language_override_var.get() else None
        except ValueError:
            messagebox.showerror("语言无效", "请输入有效的语言代码，例如 ja-JP、en-US 或 zh-CN。")
            return
        if not Path(row.path).exists():
            messagebox.showerror("启动失败", f"找不到文件 {row.path}")
            return
        if not self.service.process or self.service.process.poll() is not None:
            messagebox.showwarning("代理未启动", "请先启动代理服务器。")
            return
        if not self._confirm_codex_relaunch(automatic=automatic):
            return
        # Electron may activate an existing instance instead of inheriting new launch settings.
        for process in psutil.process_iter(["name", "cmdline"]):
            try:
                name = (process.info["name"] or "").lower()
                if (sys.platform == "darwin" and process.info["name"] in {"Codex", "ChatGPT"}) or name == "chatgpt.exe" or (
                    name == "codex.exe" and (
                        "app-server" in (process.info["cmdline"] or [])
                        or not self._is_cli_codex_executable(Path(row.path))
                    )
                ):
                    messagebox.showwarning("需要重新启动", "请先完全退出正在运行的 ChatGPT / Codex，再启动以应用时区和语言。")
                    return
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        self._stop_timezone_proxies()
        self._timezone_launch_cancel = Event()
        launch_cancel = self._timezone_launch_cancel
        self._persist_config()
        self._timezone_launch_busy = True
        self._service_status_var.set(f"正在准备覆盖代理: 时区 {timezone_name or '关闭'}，语言 {language_name or '关闭'}")
        self._set_timezone_launch_busy(True)
        upstream_port = self.service.config.port

        def worker() -> None:
            proxy = None
            error = ""
            try:
                proxy = TimezoneProxyService(timezone_name, upstream_port, language_name)
                if self._closing or launch_cancel.is_set():
                    return
                self._timezone_proxies.append(proxy)
                ok, error = proxy.run()
                if not ok:
                    proxy.stop()
            except Exception as exc:
                error = str(exc)
                if proxy is not None:
                    proxy.stop()
            if self._closing or launch_cancel.is_set():
                if proxy is not None:
                    proxy.stop()
                return
            self._post_ui(lambda: self._finish_timezone_launch(row, proxy, error, launch_cancel))

        Thread(target=worker, daemon=True).start()

    def _confirm_codex_relaunch(self, *, automatic: bool = False) -> bool:
        """启动安装项前处理已存在的 Codex/ChatGPT 进程。"""
        process_rows = self._list_codex_process_rows()
        if not process_rows:
            return True
        if not automatic and not messagebox.askyesno(
            "Codex 已在运行",
            "检测到 Codex/ChatGPT 已在运行，是否结束现有进程并重新启动？",
        ):
            return False
        try:
            errors = self._stop_codex_process_rows(process_rows, wait_for_exit=automatic)
        except (OSError, psutil.Error) as exc:
            errors = [str(exc)]
        if errors:
            messagebox.showerror("结束进程失败", "\n".join(errors))
            return False
        return True

    def _stop_codex_process_rows(self, process_rows: list[CodexProcessRow], *, wait_for_exit: bool) -> list[str]:
        process_ids = [row.pid for row in process_rows]
        item_depths = {str(pid): 0 for pid in process_ids}
        processes: dict[int, psutil.Process] = {}
        if wait_for_exit:
            pending_rows = list(process_rows)
            while pending_rows:
                row = pending_rows.pop()
                pending_rows.extend(row.children)
                if row.pid not in processes:
                    try:
                        processes[row.pid] = psutil.Process(row.pid)
                    except psutil.NoSuchProcess:
                        continue
            process_ids = [pid for pid in process_ids if pid in processes]
        errors = self._kill_process_ids(process_ids, item_depths)
        if wait_for_exit and processes:
            _, alive = psutil.wait_procs(processes.values(), timeout=5)
            if not alive:
                return []
            errors.extend(f"PID {process.pid}: 进程结束超时" for process in alive)
        return errors

    def _set_timezone_launch_busy(self, busy: bool) -> None:
        for button in self._launch_buttons.values():
            button.config(state=tk.DISABLED if busy else tk.NORMAL)
        self._timezone_combo.config(
            state=tk.NORMAL if not busy and self.timezone_override_var.get() else tk.DISABLED)
        self._language_combo.config(
            state=tk.NORMAL if not busy and self.language_override_var.get() else tk.DISABLED)

    def _on_timezone_edited(self, _event=None) -> None:
        self._timezone_combo.config(
            state=tk.NORMAL if not self._timezone_launch_busy and self.timezone_override_var.get() else tk.DISABLED)
        self._language_combo.config(
            state=tk.NORMAL if not self._timezone_launch_busy and self.language_override_var.get() else tk.DISABLED)
        self._configure_quota_warmup()
        self._persist_config()

    def _finish_timezone_launch(self, row, proxy, error: str, cancel_event: Event | None = None) -> None:
        if self._closing or (cancel_event is not None and cancel_event.is_set()):
            if proxy is not None:
                proxy.stop()
                if proxy in self._timezone_proxies:
                    self._timezone_proxies.remove(proxy)
            return
        self._timezone_launch_busy = False
        self._set_timezone_launch_busy(False)
        if not error and (not self.service.process or self.service.process.poll() is not None):
            error = "主代理已停止，请重新启动服务器后重试。"
        if error:
            if proxy is not None:
                proxy.stop()
                if proxy in self._timezone_proxies:
                    self._timezone_proxies.remove(proxy)
            self._service_status_var.set("覆盖代理启动失败")
            messagebox.showerror("启动失败", error)
            return
        if proxy not in self._timezone_proxies:
            self._timezone_proxies.append(proxy)
        try:
            if not self._launch_codex_process(row, proxy.config.port, True):
                proxy.stop()
                self._timezone_proxies.remove(proxy)
                self._service_status_var.set("Codex 启动未完成")
                return
            self._service_status_var.set(
                f"覆盖规则已准备: 时区 {proxy.timezone_name or '关闭'}，语言 {proxy.language_name or '关闭'}，实际结果请查看日志")
        except Exception as exc:
            proxy.stop()
            self._timezone_proxies.remove(proxy)
            messagebox.showerror("启动失败", str(exc))

    def _stop_timezone_proxies(self) -> None:
        self._timezone_launch_cancel.set()
        self._timezone_launch_busy = False
        self._set_timezone_launch_busy(False)
        for proxy in self._timezone_proxies:
            proxy.stop()
        self._timezone_proxies.clear()

    def _launch_codex_process(self, row: CodexInstallRow, proxy_port: int | None = None,
                              timezone_active: bool = False) -> bool:
        exe = Path(row.path)
        app_id = packaged_app_id(exe)
        if not exe.exists():
            messagebox.showerror("启动失败", f"找不到文件 {row.path}")
            return False
        if not (self.service.process and self.service.process.poll() is None):
            self._service_status_var.set("代理尚未启动，请先点击“启动服务器”")
            messagebox.showwarning("代理未启动", "请先点击“启动服务器”，等待代理运行后再启动 Codex。")
            return False
        if not app_id:
            ok, message = self.service.ensure_launch_permissions(exe)
            if not ok:
                messagebox.showerror("启动失败", message)
                return False
        proxy_port = proxy_port or self.service.config.port
        bypass_proxy = self._is_relay_active() and not timezone_active
        env = os.environ.copy()
        proxy_url = f"http://127.0.0.1:{proxy_port}"
        proxy_env_keys = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")
        if bypass_proxy:
            for key in proxy_env_keys:
                env.pop(key, None)
        else:
            for key in proxy_env_keys:
                env[key] = proxy_url
        env["NO_PROXY"] = "" if timezone_active else "localhost,127.0.0.1"
        env["no_proxy"] = env["NO_PROXY"]
        current_dir = str(exe.parent)
        print(f"[ProxyWindow] 启动外部程序: {exe.name}", flush=True)
        if self._is_cli_codex_executable(exe):
            if sys.platform == "darwin":
                from app.services.macos_launch import launch_terminal
                try:
                    launch_terminal(exe, env, (*proxy_env_keys, "NO_PROXY", "no_proxy"))
                except subprocess.SubprocessError as exc:
                    messagebox.showerror("终端启动失败", str(exc))
                    return False
                return True
            subprocess.Popen(
                f'cmd.exe /k ""{exe}""',
                cwd=current_dir,
                env=env,
                creationflags=getattr(subprocess, "CREATE_NEW_CONSOLE", 0),
            )
            return True
        args = [str(exe)]
        if sys.platform == "darwin" and exe.name in ("Codex", "ChatGPT") and messagebox.askyesno(
            "共享启动（实验性）", "是否为远程状态服务启用共享启动？\n"
            "桌面端将通过本机适配器连接应用自带的 App Server。选择“否”可普通启动。",
            default="no",
        ):
            from app.services.mac_stdio import shared_environment
            try:
                env = shared_environment(exe, env)
            except (OSError, RuntimeError) as exc:
                messagebox.showwarning("无法共享启动", str(exc))
                return False
        if self.codex_retry_service.debugging_enabled:
            if self.codex_retry_service.running_without_debugging(exe):
                messagebox.showwarning("需要重新启动", "请先完全退出 Codex，再从管理器启动，以启用默认调试连接。")
                return False
            args.extend(self.codex_retry_service.launch_arguments)
        if exe.name.lower() == "chatgpt.exe" or timezone_active or (sys.platform == "darwin" and exe.name == "Codex"):
            if bypass_proxy:
                args.append("--no-proxy-server")
            else:
                args.extend(
                    [
                        f"--proxy-server={proxy_url}",
                        "--proxy-bypass-list=<-loopback>" if timezone_active else "--proxy-bypass-list=localhost;127.0.0.1;<local>",
                    ]
                )
        if app_id:
            ok, message = self.codex_local_config_service.set_proxy_environment(
                None if bypass_proxy else proxy_url, bypass_local=not timezone_active,
            )
            if not ok:
                messagebox.showerror("启动失败", message)
                return False
            if not bypass_proxy:
                for process in psutil.process_iter(["name", "cmdline"]):
                    try:
                        if process.info["name"] != "codex.exe" or "app-server" not in (process.info["cmdline"] or []):
                            continue
                        if process.environ().get("HTTPS_PROXY") != proxy_url:
                            messagebox.showwarning(
                                "Codex 未接入负载代理",
                                "Codex 已在运行，现有进程没有使用负载代理。请完全退出 Codex 后再点击启动。",
                            )
                            return False
                    except (psutil.NoSuchProcess, psutil.AccessDenied):
                        continue
            try:
                launched_at = time.time()
                pid = activate_packaged_app(app_id, args[1:])
            except OSError as exc:
                self.codex_local_config_service.set_proxy_environment(None)
                messagebox.showerror("启动失败", str(exc))
                return False
            self.codex_retry_service.start()
            self._app_server_mqtt.start_after_launch(exe, pid, launched_at)
            return True
        launched_at = time.time()
        process = subprocess.Popen(
            args,
            cwd=current_dir,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        self.codex_retry_service.start()
        if sys.platform == "win32":
            self._app_server_mqtt.start_after_launch(exe, process.pid, launched_at)
        return True

    def _is_cli_codex_executable(self, path: Path) -> bool:
        if sys.platform == "darwin":
            return path.name == "codex" and path.parent.name != "MacOS"
        normalized_path = str(path).replace("/", "\\").lower()
        return path.name.lower() == "codex.exe" and normalized_path.endswith("\\codex\\codex.exe")

    def _iter_codex_executables(self, root: Path) -> list[Path]:
        matches: list[Path] = []
        for path in root.rglob("*"):
            if path.is_file() and path.name.lower() in {"codex.exe", "chatgpt.exe", "code"}:
                matches.append(path)
        return matches

    def _iter_code_executables(self, root: Path) -> list[Path]:
        matches: list[Path] = []
        for path in root.rglob("*"):
            if path.is_file() and path.name in {"code.exe", "codex.exe", "Code", "Codex.exe"}:
                matches.append(path)
        return matches

    def _extract_version(self, folder_name: str) -> str:
        match = re.match(r"^OpenAI\.(?:Codex|ChatGPT)_(\d+(?:\.\d+)*)_", folder_name)
        if match:
            return match.group(1)
        return ""

    def _format_size(self, size_bytes: int) -> str:
        if size_bytes < 1024:
            return f"{size_bytes} B"
        if size_bytes < 1024 * 1024:
            return f"{size_bytes / 1024:.1f} KB"
        return f"{size_bytes / (1024 * 1024):.1f} MB"

    def _format_traffic_bytes(self, size_bytes: int, precision: int = 1) -> str:
        if size_bytes < 1024:
            return f"{size_bytes}B"
        if size_bytes < 1024 * 1024:
            return f"{size_bytes / 1024:.{precision}f}K"
        if size_bytes < 1024 * 1024 * 1024:
            return f"{size_bytes / (1024 * 1024):.{precision}f}M"
        return f"{size_bytes / (1024 * 1024 * 1024):.{precision}f}G"

    def _tray_icon_watchdog(self) -> None:
        if self._closing:
            return
        try:
            self._recover_tray_icon_if_needed()
        except Exception as exc:
            print(f"[Tray] 托盘恢复检查失败，将稍后重试: {exc}", flush=True)
        finally:
            if not self._closing:
                self.root.after(_TRAY_WATCHDOG_INTERVAL_MS, self._tray_icon_watchdog)

    def _recover_tray_icon_if_needed(self) -> None:
        if self._closing:
            return
        if self._tray_icon is None or not self._tray_icon.ensure_registered():
            if self._tray_icon is not None:
                try:
                    self._tray_icon.stop()
                except Exception:
                    pass
                self._tray_icon = None
            self._tray_icon_visible = False
            self._add_tray_icon()
            print("[Tray] 已重新创建托盘图标", flush=True)

    def _hide_to_tray(self) -> None:
        self._add_tray_icon()
        self.root.withdraw()

    def request_restore_window(self) -> None:
        self._post_ui(self.restore_window)

    def restore_window(self) -> None:
        self._restore_from_tray()

    def _restore_from_tray(self) -> None:
        self.root.deiconify()
        self.root.lift()
        try:
            self.root.attributes("-topmost", True)
            self.root.after(200, lambda: self.root.attributes("-topmost", False))
        except tk.TclError:
            pass
        self.root.focus_force()

    def _add_tray_icon(self) -> None:
        if self._tray_icon_visible:
            return
        if self._tray_icon is not None:
            try:
                self._tray_icon.stop()
            except Exception:
                pass
            self._tray_icon = None
        menu = pystray.Menu(
            pystray.MenuItem("显示", self._on_tray_show, default=True),
            pystray.MenuItem("退出", self._on_tray_exit),
        )
        self._tray_icon = RecoverableTrayIcon(_TRAY_ICON_TIP, self._load_tray_icon(), self._build_tray_icon_tip(), menu)
        if sys.platform == "darwin":
            # AppKit 的状态栏操作必须留在 Tk 主线程。
            self._tray_icon.run_detached(setup=lambda icon: None)
            self._tray_icon.visible = True
        else:
            self._tray_icon.run_detached()
        self._tray_icon_visible = True

    def _remove_tray_icon(self) -> None:
        if not self._tray_icon_visible and self._tray_icon is None:
            return
        if self._tray_icon is not None:
            self._tray_icon.stop()
            self._tray_icon = None
        self._tray_icon_visible = False

    def _on_tray_show(self, _icon: pystray.Icon, _item: pystray.MenuItem) -> None:
        self._post_ui(self._restore_from_tray)

    def _on_tray_exit(self, _icon: pystray.Icon, _item: pystray.MenuItem) -> None:
        self._post_ui(self._exit_app)

    def _refresh_tray_icon_tooltip(self, rows: list[AuthFileRow] | None = None) -> None:
        if not self._tray_icon_visible or self._tray_icon is None:
            return
        self._tray_icon.title = self._build_tray_icon_tip(rows)

    def _build_tray_icon_tip(self, rows: list[AuthFileRow] | None = None) -> str:
        auth_rows = rows if rows is not None else self.auth_sync_service.list_auth_rows()
        heading = f"{_TRAY_ICON_TIP}\n{self._token_speed_var.get()}"
        if not auth_rows:
            return heading
        current_refresh_token, load_refresh_token = self._get_auto_load_marks()
        lines = [heading]
        for row in auth_rows[:_TRAY_ICON_MAX_ROWS]:
            marks = []
            if row.refresh_token == current_refresh_token:
                marks.append("当前")
            if row.refresh_token == load_refresh_token:
                marks.append("负载")
            mark_text = f"[{'/'.join(marks)}] " if marks else ""
            account_id = self._shorten_middle(row.account_id, 6, 4) if row.account_id else "-"
            quota = row.quota or "-"
            lines.append(f"{mark_text}{account_id} {quota}")
        if len(auth_rows) > _TRAY_ICON_MAX_ROWS:
            lines.append("...")
        tip = "\n".join(lines)
        if len(tip) <= _TRAY_ICON_MAX_TIP_LENGTH:
            return tip
        truncated_lines = [lines[0]]
        for line in lines[1:]:
            candidate = "\n".join(truncated_lines + [line])
            if len(candidate) > _TRAY_ICON_MAX_TIP_LENGTH - 4:
                truncated_lines.append("...")
                break
            truncated_lines.append(line)
        return "\n".join(truncated_lines)

    def _load_tray_icon(self) -> Image.Image:
        icon_path = self._get_icon_path()
        if icon_path.exists():
            return Image.open(icon_path)
        return Image.new("RGBA", (64, 64), "#2d8cff")

    def _get_icon_path(self) -> Path:
        if getattr(sys, "frozen", False):
            base_dir = Path(sys.executable).resolve().parent
        else:
            base_dir = Path(__file__).resolve().parents[2]
        return base_dir / "icon" / ("tray_icon.png" if sys.platform == "darwin" else "tray_icon.ico")

    def _on_close(self) -> None:
        for child in self.root.winfo_children():
            if not isinstance(child, tk.Toplevel):
                continue
            try:
                if child.winfo_exists() and child.state() != _WINDOW_STATE_WITHDRAWN:
                    return
            except tk.TclError:
                continue
        self._hide_to_tray()

    def _exit_app(self) -> None:
        if not messagebox.askyesno("退出确认", "确认退出程序吗？"):
            return
        self._shutdown_app()

    def _shutdown_for_update(self) -> None:
        self._shutdown_app()

    def _shutdown_app(self) -> None:
        self._closing = True
        self.quota_recovery_service.set_enabled(False)
        self._app_server_mqtt.stop(wait=True)
        self.codex_retry_service.stop()
        if self._token_history_window is not None and self._token_history_window.window.winfo_exists():
            self._token_history_window.close()
        self._remove_tray_icon()
        self._persist_config()
        self.quota_warmup_service.stop()
        self.auth_reset_credit_service.stop()
        self.auth_usage_service.stop()
        self.auth_sync_service.stop()
        self.auth_login_service.cancel_login()
        self._install_refresh_executor.shutdown(wait=False, cancel_futures=True)
        self._low_price_seller_info_executor.shutdown(wait=False, cancel_futures=True)
        self._stop_timezone_proxies()
        self.service.stop()
        self.codex_local_config_service.set_proxy_environment(None)
        self._auto_load_control_stop.set()
        if self._auto_load_control_socket is not None:
            try:
                self._auto_load_control_socket.close()
            except OSError:
                pass
        self._token_history_service.stop()
        self.root.destroy()

    def _open_app_server_mqtt(self) -> None:
        dialog = self._app_server_mqtt_window
        if dialog is not None and dialog.window.winfo_exists():
            dialog.show()
            return
        self._app_server_mqtt_window = AppServerMqttWindow(self.root, self._app_server_mqtt)
