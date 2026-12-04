from __future__ import annotations

from collections import deque

from app.services.rate_limit_detector import is_rate_limit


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
        self._failovers: dict[str, tuple[str, object]] = {}
        self._failover_attempts: deque[str] = deque(maxlen=2048)

    def set_enabled(self, enabled: bool) -> None:
        self.enabled = enabled
        if not enabled:
            self.pending.clear()
            self._continued.clear()
            self._checks.clear()
            self._failovers.clear()
            self._failover_attempts.clear()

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

    def recover_load_switch(self, thread_id, turn_id, request, schedule, post, has_backup, *, stalled=False):
        key = (thread_id, turn_id)
        if (not self.enabled or not has_backup() or key in self._handled or thread_id in self.pending
                or thread_id in self._continued or thread_id in self._failovers
                or self._failover_attempts.count(thread_id) >= 2):
            return
        check = (turn_id, object())
        self._failovers[thread_id] = check

        def valid():
            return self._failovers.get(thread_id) == check and has_backup()

        def finish():
            if self._failovers.get(thread_id) == check:
                self._failovers.pop(thread_id)

        def query(remaining, interrupted=False):
            if not valid():
                finish()
                return
            future = request("thread/turns/list", {"threadId": thread_id, "limit": 1, "itemsView": "notLoaded"})
            future.add_done_callback(lambda reply: post(lambda: receive(reply, remaining, interrupted)))

        def interrupted_reply(reply):
            if valid() and not reply.cancelled() and not reply.result().get("error"):
                schedule(250, lambda: query(6, True))
            else:
                finish()

        def started(reply):
            finish()
            if not reply.cancelled() and not reply.result().get("error"):
                self._log("负载切换后已请求继续执行", thread_id)

        def receive(reply, remaining, interrupted):
            if not valid() or reply.cancelled():
                finish()
                return
            turns = (reply.result().get("result") or {}).get("data") or []
            latest = turns[0] if turns else {}
            if latest.get("id") != turn_id:
                finish()
                return
            status = latest.get("status")
            error = latest.get("error") or {}
            if status == "inProgress":
                if remaining:
                    schedule(1000, lambda: query(remaining - 1, interrupted))
                elif stalled and not interrupted:
                    self._log("负载已切换，正在中断超时轮次", thread_id)
                    future = request("turn/interrupt", {"threadId": thread_id, "turnId": turn_id}, guard=valid)
                    future.add_done_callback(lambda result: post(lambda: interrupted_reply(result)))
                else:
                    finish()
                return
            if ((interrupted and status == "interrupted") or
                    (status == "failed" and isinstance(error, dict) and not self.is_quota_error(error, allow_message=False)
                     and (error.get("codexErrorInfo") == "rateLimitExceeded" or is_rate_limit({"error": error})))):
                self._handled.append(key)
                self._failover_attempts.append(thread_id)
                future = request("turn/start", {"threadId": thread_id, "input": []}, guard=valid)
                future.add_done_callback(lambda result: post(lambda: started(result)))
            else:
                finish()

        schedule(1000, lambda: query(3))

    def _cancel_check(self, thread_id: str) -> None:
        check = self._checks.pop(thread_id, None)
        if check is not None:
            self._handled.append((thread_id, check[0]))

    def accepts_protocol_event(self, message):
        if message.get("method") != "item/agentMessage/delta":
            return True
        params = message.get("params") or {}
        thread_id = params.get("threadId") if isinstance(params, dict) else None
        return isinstance(thread_id, str) and thread_id in self._failovers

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
            self._failovers.pop(thread_id, None)
            while thread_id in self._failover_attempts:
                self._failover_attempts.remove(thread_id)
            return
        turn = params.get("turn") or {}
        if not isinstance(turn, dict):
            return
        turn_id = turn.get("id") or params.get("turnId")
        failover = self._failovers.get(thread_id)
        if method == "item/agentMessage/delta":
            if failover and turn_id == failover[0]:
                self._failovers.pop(thread_id)
            return
        if failover and method == "turn/started" and turn_id != failover[0]:
            self._failovers.pop(thread_id, None)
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
            self._failovers.pop(thread_id, None)
            while thread_id in self._failover_attempts:
                self._failover_attempts.remove(thread_id)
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
        self._failovers.pop(thread_id, None)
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
