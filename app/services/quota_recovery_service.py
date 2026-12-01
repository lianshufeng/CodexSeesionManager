from __future__ import annotations

from collections import deque


class QuotaRecoveryService:
    """额度不足时触发矫正，在按钮倒计时结束后恢复一次执行。"""

    def __init__(self, correct_traffic, send, log):
        self._correct_traffic = correct_traffic
        self._send = send
        self._log = log
        self.enabled = False
        self.pending: set[str] = set()
        self._handled = deque(maxlen=2048)
        self._continued: set[str] = set()
        self._checks: dict[str, tuple[str, object]] = {}

    def set_enabled(self, enabled: bool) -> None:
        self.enabled = enabled
        if not enabled:
            self.pending.clear()
            self._continued.clear()
            self._checks.clear()

    @staticmethod
    def is_quota_error(error, *, allow_message=True) -> bool:
        if not isinstance(error, dict):
            return False
        code = error.get("codexErrorInfo")
        if code == "usageLimitExceeded" or error.get("code") in (
            "usage_limit_reached", "insufficient_quota", "credit_balance_exhausted",
        ):
            return True
        # 兼容旧客户端缺少错误分类的通知，仅检查错误正文。
        if not allow_message or code or error.get("code"):
            return False
        message = str(error.get("message") or "").lower()
        return any(text in message for text in (
            "you've hit your usage limit", "you’ve hit your usage limit", "quota exceeded",
            "usage limit reached", "额度不足", "额度已用完", "已达到使用上限", "已达到用量上限",
        ))

    def check_rate_limit(self, thread_id, turn_id, request, schedule, post) -> None:
        if (not self.enabled or thread_id in self.pending or thread_id in self._continued
                or (thread_id, turn_id) in self._handled):
            return
        existing = self._checks.get(thread_id)
        if existing and existing[0] == turn_id:
            return
        check = (turn_id, object())
        self._checks[thread_id] = check

        def query(remaining):
            if self._checks.get(thread_id) != check:
                return
            future = request("thread/turns/list", {"threadId": thread_id, "limit": 1, "itemsView": "notLoaded"})
            future.add_done_callback(lambda reply: post(lambda: receive(reply.result(), remaining)))

        def receive(reply, remaining):
            if self._checks.get(thread_id) != check:
                return
            turns = (reply.get("result") or {}).get("data") or []
            latest = turns[0] if turns else {}
            if remaining and (not latest or (latest.get("id") == turn_id and latest.get("status") == "inProgress")):
                schedule(1000, lambda: query(remaining - 1))
                return
            self._checks.pop(thread_id)
            if (latest.get("id") == turn_id and latest.get("status") == "failed"
                    and self.is_quota_error(latest.get("error"), allow_message=False)):
                self._log("已通过 App Server 确认该轮次额度耗尽", thread_id)
                self._queue_recovery(thread_id, turn_id)

        schedule(1000, lambda: query(3))

    def _cancel_check(self, thread_id: str) -> None:
        check = self._checks.pop(thread_id, None)
        if check is not None:
            self._handled.append((thread_id, check[0]))

    def observe(self, message: dict, direction: str = "output") -> None:
        if not self.enabled:
            return
        method, params = message.get("method"), message.get("params")
        if not isinstance(params, dict):
            return
        thread_id = params.get("threadId")
        if not isinstance(thread_id, str) or not thread_id:
            return
        if direction == "input" or method in {"thread/closed", "thread/archived", "thread/deleted"}:
            self.pending.discard(thread_id)
            self._continued.discard(thread_id)
            self._cancel_check(thread_id)
            return
        turn = params.get("turn") or {}
        if not isinstance(turn, dict):
            return
        turn_id = turn.get("id") or params.get("turnId")
        if method == "turn/started":
            self.pending.discard(thread_id)
            check = self._checks.get(thread_id)
            if check is not None and turn_id != check[0]:
                self._cancel_check(thread_id)
            return
        if method == "turn/completed" and turn.get("status") == "completed":
            self.pending.discard(thread_id)
            self._continued.discard(thread_id)
            self._cancel_check(thread_id)
            return
        error = turn.get("error") if method == "turn/completed" else params.get("error")
        if method not in {"error", "turn/completed"} or not self.is_quota_error(error):
            return
        if (method == "error" and params.get("willRetry")
                or method == "turn/completed" and turn.get("status") != "failed"):
            return
        if not isinstance(turn_id, str) or not turn_id:
            return
        self._queue_recovery(thread_id, turn_id)

    def _queue_recovery(self, thread_id: str, turn_id: str) -> None:
        key = (thread_id, turn_id)
        if key in self._handled or thread_id in self._continued:
            return
        self._handled.append(key)
        self._checks.pop(thread_id, None)
        self.pending.add(thread_id)
        self._log("额度不足，矫正流量后等待 5 秒恢复执行", thread_id)
        self._correct_traffic()

    def correction_finished(self) -> None:
        if not self.enabled:
            return
        pending = self.pending.copy()
        self.pending.clear()
        for thread_id in pending:
            self._continued.add(thread_id)
            self._send(thread_id)
