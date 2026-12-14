from __future__ import annotations

from collections import OrderedDict, deque
from collections.abc import Callable
from dataclasses import dataclass, field
from time import monotonic

from app.services.rate_limit_detector import is_rate_limit

_FAILOVER_LIMIT = 4
_FAILOVER_WINDOW_SECONDS = 120


@dataclass
class _FailoverEpisode:
    started: float
    accounts: set[str] = field(default_factory=set)
    attempts: int = 0
    resumed_turn: str = ""
    starting: bool = False


@dataclass
class _PausedGoal:
    resume_turn: Callable | None = None
    confirmed: bool = False


@dataclass
class _GoalRecovery:
    activating: bool = False
    started_turn: str = ""
    active: bool = False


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
        self._checks: dict[str, tuple[str, bool, object]] = {}
        self._goal_recoveries: dict[str, _GoalRecovery] = {}
        self._failovers: dict[str, tuple[str, Callable]] = {}
        self._pauses: dict[str, object] = {}
        self._paused_goals: dict[str, _PausedGoal] = {}
        self._latest_turns: OrderedDict[str, str] = OrderedDict()
        self._manual_stops: set[str] = set()
        self._episodes: OrderedDict[str, _FailoverEpisode] = OrderedDict()

    def set_enabled(self, enabled: bool) -> None:
        self.enabled = enabled
        if not enabled:
            self.pending.clear()
            self._continued.clear()
            self._checks.clear()
            self._goal_recoveries.clear()
            self._failovers.clear()
            self._pauses.clear()
            self._paused_goals.clear()
            self._latest_turns.clear()
            self._manual_stops.clear()
            self._episodes.clear()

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

    def check_rate_limit(self, thread_id, turn_id, request, schedule, post, *, has_candidate=None) -> None:
        if (not self.enabled or thread_id in self.pending or thread_id in self._continued
                or thread_id in self._pauses or thread_id in self._manual_stops
                or (thread_id, turn_id) in self._handled):
            return
        existing = self._checks.get(thread_id)
        waiting_for_account = has_candidate is not None
        if existing and existing[0] == turn_id and (existing[1] or not waiting_for_account):
            return
        check = (turn_id, waiting_for_account, object())
        self._checks[thread_id] = check
        if has_candidate is not None:
            self._log(f"自动负载无可用账号，等待账号恢复，轮次 {turn_id}", thread_id)

        def query(remaining):
            if self._checks.get(thread_id) != check:
                return
            if has_candidate is not None and not has_candidate():
                schedule(5000, lambda: query(remaining))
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
            if has_candidate is not None:
                if latest.get("id") == turn_id and latest.get("status") == "failed":
                    self._handled.append((thread_id, turn_id))
                    self._send(thread_id, after_no_candidates=True)
                else:
                    self._log(f"自动恢复已停止：无法确认原轮次因无可用账号而失败，轮次 {turn_id}", thread_id)
                return
            if (latest.get("id") == turn_id and latest.get("status") == "failed"
                    and self.is_quota_error(latest.get("error"), allow_message=False)):
                self._log("已通过 App Server 确认该轮次额度耗尽", thread_id)
                self._queue_recovery(thread_id, turn_id)

        schedule(1000, lambda: query(15 if waiting_for_account else 3))

    def recover_load_switch(self, thread_id, turn_id, request, schedule, post, has_backup, *,
                            stalled=False, failed_account="", prepare_backup=None):
        key = (thread_id, turn_id)
        if (not self.enabled or key in self._handled or thread_id in self.pending
                or thread_id in self._continued or thread_id in self._failovers
                or thread_id in self._pauses or thread_id in self._manual_stops):
            return
        episode = self._episodes.get(thread_id)
        if episode is None:
            episode = self._episodes[thread_id] = _FailoverEpisode(monotonic())
            if len(self._episodes) > 2048:
                self._episodes.popitem(last=False)
        if failed_account:
            episode.accounts.add(failed_account)
        if episode.attempts >= _FAILOVER_LIMIT or monotonic() - episode.started >= _FAILOVER_WINDOW_SECONDS:
            self._log(f"自动恢复已停止：达到次数或时间上限，轮次 {turn_id}", thread_id)
            return
        if (prepare_backup is not None and not prepare_backup(frozenset(episode.accounts))) or not has_backup():
            self._log(f"自动恢复已停止：没有未尝试的可用备选账号，轮次 {turn_id}", thread_id)
            return

        def resume(guard=None):
            if self._failovers.get(thread_id) != check or key in self._handled:
                return
            self._handled.append(key)
            episode.attempts += 1
            episode.starting = True
            episode.resumed_turn = ""
            future = request("turn/start", {"threadId": thread_id, "input": []}, guard=guard or valid)
            future.add_done_callback(lambda result: post(lambda: started(result)))

        check = (turn_id, resume)
        self._failovers[thread_id] = check

        def valid():
            return (self._failovers.get(thread_id) == check and self._episodes.get(thread_id) is episode
                    and thread_id not in self._pauses
                    and monotonic() - episode.started < _FAILOVER_WINDOW_SECONDS and has_backup())

        def finish(reason=""):
            if self._failovers.get(thread_id) == check:
                self._failovers.pop(thread_id)
                if reason:
                    self._log(f"自动恢复已停止：{reason}，轮次 {turn_id}", thread_id)

        def query(remaining):
            if thread_id in self._pauses:
                return
            if not valid():
                finish("备选账号或恢复时限已变化")
                return
            future = request("thread/turns/list", {"threadId": thread_id, "limit": 1, "itemsView": "notLoaded"})
            future.add_done_callback(lambda reply: post(lambda: receive(reply, remaining)))

        def interrupted_reply(reply):
            if self._failovers.get(thread_id) != check or thread_id in self._pauses:
                return
            if not reply.cancelled() and not reply.result().get("error"):
                self._schedule_pause(thread_id, turn_id, request, schedule, post)
            else:
                finish("中断请求失败或备选已变化")

        def started(reply):
            if not reply.cancelled() and not reply.result().get("error"):
                turn = (reply.result().get("result") or {}).get("turn") or {}
                if self._episodes.get(thread_id) is episode:
                    episode.resumed_turn = turn.get("id") or episode.resumed_turn
                self._log(f"负载切换后已请求继续执行，原轮次 {turn_id}", thread_id)
                finish()
            else:
                episode.starting = False
                if self._failovers.get(thread_id) == check:
                    self._pauses.pop(thread_id, None)
                finish("继续请求失败")

        def receive(reply, remaining):
            if thread_id in self._pauses:
                return
            if not valid() or reply.cancelled():
                finish("备选账号或查询状态已变化")
                return
            result = reply.result().get("result")
            if not isinstance(result, dict):
                finish("App Server 轮次查询失败")
                return
            turns = result.get("data") or []
            latest = turns[0] if turns else {}
            if latest.get("id") != turn_id:
                finish("原轮次已变化或无法确认")
                return
            status = latest.get("status")
            error = latest.get("error") or {}
            if status == "inProgress":
                if remaining:
                    schedule(1000, lambda: query(remaining - 1))
                elif stalled:
                    self._log(f"负载已切换，正在中断超时轮次 {turn_id}", thread_id)
                    future = request("turn/interrupt", {"threadId": thread_id, "turnId": turn_id}, guard=valid)
                    future.add_done_callback(lambda result: post(lambda: interrupted_reply(result)))
                else:
                    finish("轮次仍在运行，未满足定向中断条件")
                return
            if (status == "failed" and isinstance(error, dict) and not self.is_quota_error(error, allow_message=False)
                    and (error.get("codexErrorInfo") == "rateLimitExceeded" or is_rate_limit({"error": error}))):
                resume()
            else:
                finish(f"轮次状态 {status} 不满足继续条件")

        schedule(1000, lambda: query(3))

    def _schedule_goal(self, thread_id, request, schedule, post, is_open):
        previous = self._paused_goals.get(thread_id)
        if (thread_id in self._manual_stops or (previous and not previous.confirmed)
                or thread_id in self._goal_recoveries):
            return
        pending = self._paused_goals[thread_id] = _PausedGoal()
        if previous:
            pending.resume_turn = previous.resume_turn

        def valid():
            return self.enabled and is_open() and self._paused_goals.get(thread_id) is pending and not pending.confirmed

        def confirm(reply):
            if not valid():
                return
            result = None if reply.cancelled() else reply.result().get("result")
            goal = result.get("goal") if isinstance(result, dict) else None
            active = isinstance(goal, dict) and goal.get("threadId") == thread_id and goal.get("status") == "active"
            self._finish_goal_pause(thread_id, schedule, active)

        def activate():
            if valid():
                future = request("thread/goal/set", {"threadId": thread_id, "status": "active"}, guard=valid)
                future.add_done_callback(lambda reply: post(lambda: confirm(reply)))

        self._log("目标已暂停，1 秒后恢复目标", thread_id)
        schedule(1000, activate)

    def _finish_goal_pause(self, thread_id, schedule, active):
        pending = self._paused_goals.get(thread_id)
        if pending is None or pending.confirmed:
            return
        pending.confirmed = True
        self._log("目标已恢复为执行状态" if active else "未确认目标恢复", thread_id)

        def release():
            if self._paused_goals.get(thread_id) is pending:
                self._paused_goals.pop(thread_id)
                if pending.resume_turn:
                    pending.resume_turn()

        # 目标激活可能自行启动轮次，给 turn/started 留出通知时间。
        if active:
            schedule(1000, release)
        else:
            release()

    def _schedule_pause(self, thread_id, turn_id, request, schedule, post, is_open=lambda: True):
        # 同一轮次可能先后收到中断回执和轮次中断通知。
        failover = self._failovers.get(thread_id)
        if failover:
            if turn_id and turn_id != failover[0]:
                return
            turn_id = failover[0]
        if (not self.enabled or thread_id in self._manual_stops or thread_id in self._pauses
                or thread_id in self._goal_recoveries
                or (turn_id and self._latest_turns.get(thread_id, turn_id) != turn_id)
                or (turn_id and (thread_id, turn_id) in self._handled)):
            return
        self._checks.pop(thread_id, None)
        self.pending.discard(thread_id)
        token = self._pauses[thread_id] = object()

        def valid():
            return self.enabled and is_open() and self._pauses.get(thread_id) is token

        def done(reply):
            if valid() and (reply.cancelled() or reply.result().get("error")):
                self._pauses.pop(thread_id)
                self._log("自动恢复已停止：继续请求失败", thread_id)

        def resume():
            if not valid():
                return
            pending = self._paused_goals.get(thread_id)
            if pending:
                pending.resume_turn = resume
                return
            if failover:
                failover[1](valid)
                return
            if turn_id:
                self._handled.append((thread_id, turn_id))
            future = request("turn/start", {"threadId": thread_id, "input": []}, guard=valid)
            future.add_done_callback(lambda reply: post(lambda: done(reply)))

        self._log("收到暂停通知，1 秒后继续执行", thread_id)
        schedule(1000, resume)

    def _cancel_check(self, thread_id: str) -> None:
        check = self._checks.pop(thread_id, None)
        if check is not None:
            self._handled.append((thread_id, check[0]))

    def accepts_protocol_event(self, message):
        if message.get("method") != "item/agentMessage/delta":
            return True
        params = message.get("params") or {}
        thread_id = params.get("threadId") if isinstance(params, dict) else None
        return isinstance(thread_id, str) and (thread_id in self._failovers or thread_id in self._pauses)

    def observe_model_progress(self, thread_id, turn_id, account_label):
        episode = self._episodes.get(thread_id)
        failover = self._failovers.get(thread_id)
        if failover and failover[0] == turn_id:
            self._pauses.pop(thread_id, None)
            self._failovers.pop(thread_id)
            self._episodes.pop(thread_id, None)
            self._log(f"原轮次已有模型输出，取消接管，轮次 {turn_id}，账号 {account_label}", thread_id)
        elif episode and episode.resumed_turn == turn_id:
            self._episodes.pop(thread_id)
            self._log(f"自动恢复成功，轮次 {turn_id}，实际账号 {account_label}", thread_id)

    def observe(self, message: dict, direction: str = "output", *, request=None, schedule=None,
                post=None, is_open=lambda: True) -> None:
        if not self.enabled:
            return
        method, params = message.get("method"), message.get("params")
        if not isinstance(params, dict):
            return
        goal = params.get("goal")
        thread_id = params.get("threadId")
        if not thread_id and method == "thread/goal/updated" and isinstance(goal, dict):
            thread_id = goal.get("threadId")
        if not isinstance(thread_id, str) or not thread_id:
            return
        failover = self._failovers.get(thread_id)

        def cancel_failover():
            if failover:
                self._failovers.pop(thread_id, None)
                self._log(f"结束原轮次跟踪：收到 {direction} {method}，原轮次 {failover[0]}", thread_id)

        if direction == "input" or method in {"thread/closed", "thread/archived", "thread/deleted"}:
            self._pauses.pop(thread_id, None)
            self._paused_goals.pop(thread_id, None)
            self._manual_stops.add(thread_id)
            self.pending.discard(thread_id)
            self._goal_recoveries.pop(thread_id, None)
            self._continued.discard(thread_id)
            self._cancel_check(thread_id)
            cancel_failover()
            self._episodes.pop(thread_id, None)
            return
        turn = params.get("turn") or {}
        if not isinstance(turn, dict):
            return
        turn_id = turn.get("id") or params.get("turnId")
        if method == "thread/goal/updated" and isinstance(goal, dict):
            if goal.get("threadId", thread_id) != thread_id:
                return
            if goal.get("status") == "paused" and request is not None:
                self._schedule_goal(thread_id, request, schedule, post, is_open)
            elif goal.get("status") and goal.get("status") != "paused":
                self._finish_goal_pause(thread_id, schedule, goal["status"] == "active")
            return
        if method == "thread/goal/cleared":
            # 正常完成后也会清除目标，只有明确的中断才能触发轮次恢复。
            self._finish_goal_pause(thread_id, schedule, False)
            return
        if method == "turn/completed" and turn.get("status") == "interrupted":
            if request is not None:
                self._schedule_pause(thread_id, turn_id, request, schedule, post, is_open)
            return
        if method == "turn/started":
            self._manual_stops.discard(thread_id)
            if isinstance(turn_id, str) and turn_id:
                self._latest_turns[thread_id] = turn_id
                self._latest_turns.move_to_end(thread_id)
                if len(self._latest_turns) > 2048:
                    self._latest_turns.popitem(last=False)
        elif turn_id and self._latest_turns.get(thread_id, turn_id) != turn_id:
            return
        if method in {"turn/started", "turn/completed", "item/agentMessage/delta"}:
            self._pauses.pop(thread_id, None)
        if method == "item/agentMessage/delta":
            if failover and turn_id == failover[0]:
                cancel_failover()
                self._episodes.pop(thread_id, None)
            return
        if failover and method == "turn/started" and turn_id != failover[0]:
            cancel_failover()
        if method == "turn/started":
            recovery = self._goal_recoveries.get(thread_id)
            if recovery is not None:
                if recovery.activating and isinstance(turn_id, str) and turn_id:
                    if not recovery.started_turn:
                        recovery.started_turn = turn_id
                        self._continued.discard(thread_id)
                    if recovery.active:
                        self._goal_recoveries.pop(thread_id, None)
                        self._log("目标恢复后已观察到新轮次开始", thread_id)
                else:
                    self._goal_recoveries.pop(thread_id, None)
            episode = self._episodes.get(thread_id)
            if episode and episode.starting:
                episode.resumed_turn = turn_id
                episode.starting = False
            self.pending.discard(thread_id)
            check = self._checks.get(thread_id)
            if check is not None and turn_id != check[0]:
                self._cancel_check(thread_id)
            return
        if method == "turn/completed" and turn.get("status") == "completed":
            if turn_id:
                self._handled.append((thread_id, turn_id))
            self.pending.discard(thread_id)
            self._continued.discard(thread_id)
            self._cancel_check(thread_id)
            cancel_failover()
            self._episodes.pop(thread_id, None)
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
        if key in self._handled or thread_id in self._continued or thread_id in self._pauses:
            return
        recovery = self._goal_recoveries.get(thread_id)
        if recovery is not None and recovery.started_turn == turn_id:
            self._goal_recoveries.pop(thread_id, None)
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

    def continue_after_quota_error(self, thread_id, request, schedule, post, is_open, *,
                                   after_no_candidates=False) -> None:
        if not self.enabled or not is_open() or thread_id in self._goal_recoveries:
            return
        if thread_id in self._paused_goals:
            self._continued.discard(thread_id)
            return
        recovery = self._goal_recoveries[thread_id] = _GoalRecovery()
        params = {"threadId": thread_id}

        def valid():
            return self.enabled and is_open() and self._goal_recoveries.get(thread_id) is recovery

        def finish(message):
            self._goal_recoveries.pop(thread_id, None)
            self._log(message, thread_id)

        def send(method, payload, receive):
            future = request(method, payload, guard=(
                valid if method == "thread/goal/get" else lambda: valid() and not recovery.started_turn
            ))
            future.add_done_callback(lambda reply: post(lambda: deliver(reply, receive)))

        def deliver(reply, receive):
            if valid():
                if reply.cancelled():
                    finish("自动恢复已停止：App Server 请求已取消")
                else:
                    receive(reply.result())

        def goal_from(reply):
            result = reply.get("result")
            return result.get("goal") if isinstance(result, dict) else None

        def confirm(reply, *, rechecked=False):
            goal = goal_from(reply)
            if isinstance(goal, dict) and goal.get("threadId") == thread_id and goal.get("status") == "active":
                recovery.active = True
                self._log("目标已恢复为执行状态", thread_id)
                if recovery.started_turn:
                    finish("目标恢复后已观察到新轮次开始")
                else:
                    schedule(10000, lambda: valid() and finish("目标已恢复，10 秒内未观察到新轮次"))
            elif reply.get("deliveryUnknown") and not rechecked:
                send("thread/goal/get", params, lambda result: confirm(result, rechecked=True))
            else:
                finish("自动恢复已停止：未确认目标已恢复，请检查目标状态")

        def continue_turn(reply):
            if reply.get("error"):
                finish("自动恢复已停止：恢复轮次请求失败")
            else:
                finish("已请求恢复执行")

        def inspect(reply):
            result = reply.get("result")
            if not isinstance(result, dict) or "goal" not in result:
                finish("自动恢复已停止：无法查询目标状态，请检查 App Server 连接和目标状态")
                return
            goal = goal_from(reply)
            if goal is None:
                send("turn/start", {**params, "input": []}, continue_turn)
            elif not isinstance(goal, dict) or goal.get("threadId") != thread_id:
                finish("自动恢复已停止：目标与当前会话不匹配")
            elif (goal.get("status") in {"paused", "usageLimited"}
                  or (after_no_candidates and goal.get("status") == "blocked")):
                recovery.activating = True
                send("thread/goal/set", {**params, "status": "active"}, confirm)
            else:
                finish("自动恢复已停止：目标当前状态不支持自动恢复")

        send("thread/goal/get", params, inspect)
