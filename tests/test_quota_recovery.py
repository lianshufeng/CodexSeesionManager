import asyncio
import gc
import json
import queue
import threading
import time
import tkinter as tk
import unittest
from collections import Counter, OrderedDict, deque
from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import Mock, patch
from tkinter import ttk
from uuid import uuid4

from mitmproxy import http

from app.models import CREDENTIAL_TYPE_CODEX_AUTH
from app.services.auth_cooldown_service import AuthCooldownService
from app.services.auth_sync_service import AuthFileRow
from app.services.auth_usage_service import AuthUsageService
from app.services.app_server_mqtt_service import AppServerMqttService
from app.services.proxy_logger_addon import ProxyLoggerAddon
from app.services.quota_recovery_service import QuotaRecoveryService
from app.services.response_token_speed_service import ResponseTokenSpeedService
from app.ui.proxy_window import ProxyWindow
from app.utils.chatgpt_usage_fetcher import UsageFetchResult


def failed_turn(thread_id="thread-1", turn_id="turn-1", code="usageLimitExceeded"):
    return {"method": "turn/completed", "params": {
        "threadId": thread_id,
        "turn": {"id": turn_id, "status": "failed", "error": {
            "message": "额度不足", "codexErrorInfo": code,
        }},
    }}


class QuotaRecoveryAcceptance(unittest.TestCase):
    def setUp(self):
        self.correct = Mock()
        self.send = Mock()
        self.service = QuotaRecoveryService(self.correct, self.send, Mock())
        self.service.set_enabled(True)

    def test_quota_error_triggers_correction_then_continues_once(self):
        event = failed_turn()
        self.service.observe(event)
        self.service.observe(event)
        self.correct.assert_called_once()
        self.send.assert_not_called()
        self.service.correction_finished()
        self.service.correction_finished()
        self.send.assert_called_once_with("thread-1")

    def test_manual_continue_or_disabled_switch_cancels_pending(self):
        self.service.observe(failed_turn())
        self.service.observe({"method": "turn/start", "params": {"threadId": "thread-1"}}, "input")
        self.service.observe(failed_turn("thread-2", "turn-2"))
        self.service.set_enabled(False)
        self.service.correction_finished()
        self.send.assert_not_called()

    def test_still_exhausted_does_not_loop(self):
        self.service.observe(failed_turn())
        self.service.correction_finished()
        self.service.observe(failed_turn(turn_id="turn-2"))
        self.service.correction_finished()
        self.send.assert_called_once_with("thread-1")

    def test_goal_clear_never_starts_a_turn_after_normal_completion(self):
        for order in ("clear", "complete-clear", "clear-complete", "complete-clear-interrupt"):
            with self.subTest(order=order):
                service = QuotaRecoveryService(Mock(), Mock(), Mock())
                service.set_enabled(True)
                request, timers = Mock(), deque()
                service.observe({"method": "turn/started", "params": {"threadId": "t", "turnId": "a"}})
                for event in order.split("-"):
                    status = "completed" if event == "complete" else "interrupted"
                    message = {"method": "thread/goal/cleared", "params": {"threadId": "t"}}
                    if event != "clear":
                        message = {"method": "turn/completed", "params": {
                            "threadId": "t", "turn": {"id": "a", "status": status}}}
                    service.observe(message, request=request, schedule=lambda ms, cb: timers.append(cb),
                                    post=lambda cb: cb())
                while timers:
                    timers.popleft()()
                request.assert_not_called()

    def test_pause_events_share_one_direct_resume_and_respect_user_actions(self):
        for action in (None, "disabled", "turn/interrupt", "turn/start", "turn/steer",
                       "thread/goal/clear", "thread/closed", "turn/started", "closing"):
            with self.subTest(action=action):
                service = QuotaRecoveryService(Mock(), Mock(), Mock())
                service.set_enabled(True)
                timers = deque()
                request = Mock(return_value=Future())
                window = SimpleNamespace(
                    quota_recovery_service=service, _closing=False, _post_ui=lambda run: run(),
                    _app_server_mqtt=SimpleNamespace(request=request),
                    root=SimpleNamespace(after=lambda delay, run: timers.append((delay, run))),
                )
                bridge = AppServerMqttService()
                bridge.set_protocol_callback(lambda event, direction:
                                             ProxyWindow._observe_quota_recovery_protocol(window, event, direction))

                def emit(method, direction="output", **params):
                    bridge._notify_protocol({"method": method, "params": {"threadId": "t", **params}}, direction)

                emit("thread/goal/cleared")
                emit("turn/completed", turn={"status": "interrupted", "id": "old"})
                self.assertEqual(len(timers), 1)
                delay, run = timers.popleft()
                self.assertEqual(delay, 1000)
                request.assert_not_called()
                if action == "disabled":
                    service.set_enabled(False)
                elif action == "closing":
                    window._closing = True
                elif action in {"thread/closed", "turn/started"}:
                    emit(action, turn={"id": "new"})
                elif action:
                    emit(action, "input")
                    emit("thread/goal/cleared")
                run()
                self.assertFalse(timers)
                if action:
                    request.assert_not_called()
                else:
                    self.assertEqual(request.call_args.args, ("turn/start", {"threadId": "t", "input": []}))
                    guard = request.call_args.kwargs["guard"]
                    self.assertTrue(guard())
                    emit("thread/goal/cleared")
                    self.assertFalse(timers)
                    emit("turn/interrupt", "input")
                    self.assertFalse(guard())

    def test_goal_and_turn_pause_are_independent_in_both_orders(self):
        for order in ("goal", "goal-turn", "turn-goal"):
            for started in ("before_timer", "before_ack", "after_ack", "never"):
                with self.subTest(order=order, started=started):
                    timers = deque()
                    ack = Future()
                    request = Mock(side_effect=[ack, Future()])
                    service = QuotaRecoveryService(Mock(), Mock(), Mock())
                    service.set_enabled(True)

                    def emit(method, **params):
                        service.observe({"method": method, "params": {"threadId": "t", **params}},
                                        request=request, schedule=lambda ms, cb: timers.append((ms, cb)),
                                        post=lambda cb: cb())

                    def start(when):
                        if started == when:
                            emit("turn/started", turn={"id": "new"})

                    for event in order.split("-") * 2:
                        if event == "goal":
                            emit("thread/goal/updated", goal={"threadId": "t", "status": "paused"})
                        else:
                            emit("turn/completed", turn={"id": "old", "status": "interrupted"})
                    self.assertEqual(len(timers), len(order.split("-")))
                    start("before_timer")
                    request.assert_not_called()
                    while timers:
                        delay, run = timers.popleft()
                        self.assertEqual(delay, 1000)
                        run()
                    self.assertEqual(request.call_count, 1)
                    self.assertEqual(request.call_args.args, ("thread/goal/set", {"threadId": "t", "status": "active"}))
                    start("before_ack")
                    ack.set_result({"result": {"goal": {"threadId": "t", "status": "active"}}})
                    start("after_ack")
                    delay, run = timers.popleft()
                    self.assertEqual(delay, 1000)
                    run()
                    fallback = started == "never" and order != "goal"
                    self.assertEqual(request.call_count, 2 if fallback else 1)
                    if fallback:
                        self.assertEqual(request.call_args.args, ("turn/start", {"threadId": "t", "input": []}))

    def test_active_notification_and_ack_share_fallback_and_allow_manual_stop(self):
        for stop in (False, True):
            with self.subTest(stop=stop):
                service = QuotaRecoveryService(Mock(), Mock(), Mock())
                service.set_enabled(True)
                timers = deque()
                ack = Future()
                request = Mock(side_effect=[ack, Future()])
                options = dict(request=request, schedule=lambda ms, cb: timers.append(cb), post=lambda cb: cb())
                active = {"threadId": "t", "status": "active"}
                service.observe({"method": "thread/goal/updated", "params": {
                    "goal": {"threadId": "t", "status": "paused"}}}, **options)
                service.observe({"method": "turn/completed", "params": {
                    "threadId": "t", "turn": {"id": "old", "status": "interrupted"}}}, **options)
                timers.popleft()()
                timers.popleft()()
                service.observe({"method": "thread/goal/updated", "params": {"goal": active}}, **options)
                ack.set_result({"result": {"goal": active}})
                self.assertEqual(len(timers), 1)
                if stop:
                    service.observe({"method": "turn/interrupt", "params": {"threadId": "t"}}, "input")
                timers.popleft()()
                self.assertEqual([call.args[0] for call in request.call_args_list],
                                 ["thread/goal/set"] + ([] if stop else ["turn/start"]))

    def test_manual_actions_and_disabled_retry_cancel_goal_activation(self):
        for action in ("turn/interrupt", "thread/goal/clear", "thread/goal/set", "turn/start", "disable"):
            with self.subTest(action=action):
                timers = []
                request = Mock()
                service = QuotaRecoveryService(Mock(), Mock(), Mock())
                service.set_enabled(True)
                event = {"method": "thread/goal/updated", "params": {"threadId": "t", "goal": {"status": "paused"}}}
                options = dict(request=request, schedule=lambda ms, cb: timers.append(cb), post=lambda cb: cb())
                service.observe(event, **options)
                if action == "disable":
                    service.set_enabled(False)
                else:
                    service.observe({"method": action, "params": {"threadId": "t"}}, "input")
                service.observe(event, **options)
                self.assertEqual(len(timers), 1)
                timers.pop()()
                request.assert_not_called()

    def test_late_interruption_does_not_resume_over_a_new_turn(self):
        schedule = Mock()
        self.service.observe({"method": "turn/started", "params": {"threadId": "t", "turn": {"id": "new"}}})
        self.service.observe({"method": "turn/completed", "params": {
            "threadId": "t", "turn": {"id": "old", "status": "interrupted"},
        }}, request=Mock(), schedule=schedule, post=Mock())
        schedule.assert_not_called()

    def test_interrupted_threads_are_independent_and_manual_stop_blocks_late_clear(self):
        timers = []
        request = Mock(return_value=Future())
        options = dict(request=request, schedule=lambda ms, run: timers.append(run), post=lambda cb: cb())
        for thread in ("a", "b"):
            self.service.observe({"method": "turn/completed", "params": {
                "threadId": thread, "turn": {"id": "old", "status": "interrupted"},
            }}, **options)
        self.service.observe({"method": "turn/interrupt", "params": {"threadId": "a"}}, "input")
        self.service.observe({"method": "thread/goal/cleared", "params": {"threadId": "a"}}, **options)
        self.assertEqual(len(timers), 2)
        for run in timers:
            run()
        self.assertEqual(request.call_count, 1)
        self.assertEqual(request.call_args.args, ("turn/start", {"threadId": "b", "input": []}))

    def test_goal_can_recover_on_each_new_failed_turn_without_waiting_for_output(self):
        thread_id = "thread-1"
        requests = []

        def request(method, params, *, guard):
            self.assertTrue(guard())
            requests.append(method)
            reply = Future()
            status = "paused" if method == "thread/goal/get" else "active"
            reply.set_result({"result": {"goal": {"threadId": thread_id, "status": status}}})
            return reply

        service = QuotaRecoveryService(Mock(), lambda thread: service.continue_after_quota_error(
            thread, request, Mock(), lambda run: run(), lambda: True,
        ), Mock())
        service.set_enabled(True)
        service.observe(failed_turn())
        service.correction_finished()
        service.observe({"method": "turn/started", "params": {"threadId": thread_id, "turnId": "turn-2"}})
        service.observe(failed_turn())
        service.correction_finished()
        self.assertEqual(requests, ["thread/goal/get", "thread/goal/set"])
        service.observe(failed_turn(turn_id="turn-2"))
        service.correction_finished()
        self.assertEqual(requests, ["thread/goal/get", "thread/goal/set"] * 2)

    def test_rate_limit_recovers_once_when_notification_is_missing(self):
        callbacks = deque()
        pending_reply, failed_reply = Future(), Future()
        pending_reply.set_result({"result": {"data": [{"id": "turn-1", "status": "inProgress"}]}})
        failed_reply.set_result({"result": {"data": [failed_turn()["params"]["turn"]]}})
        request = Mock(side_effect=[pending_reply, failed_reply])
        for _ in range(2):
            self.service.check_rate_limit("thread-1", "turn-1", request, lambda _, run: callbacks.append(run), callbacks.append)
        while callbacks:
            callbacks.popleft()()
        self.assertEqual(request.call_count, 2)
        request.assert_called_with("thread/turns/list", {"threadId": "thread-1", "limit": 1, "itemsView": "notLoaded"})
        self.service.observe(failed_turn())
        self.correct.assert_called_once()
        self.send.assert_not_called()
        self.service.correction_finished()
        self.send.assert_called_once_with("thread-1")

    def test_rate_limit_does_not_resume_unrelated_or_unconfirmed_turn(self):
        for turn_id, code in (("another-turn", "usageLimitExceeded"), ("turn-1", "rateLimitExceeded"), ("turn-1", None)):
            with self.subTest(turn_id=turn_id, code=code):
                reply = Future()
                reply.set_result({"result": {"data": [failed_turn(turn_id=turn_id, code=code)["params"]["turn"]]}})
                self.service.check_rate_limit("thread-1", "turn-1", Mock(return_value=reply), lambda _, run: run(), lambda run: run())
                self.correct.assert_not_called()
                self.service.correction_finished()
                self.send.assert_not_called()

    def test_manual_input_cancels_inflight_rate_limit_check(self):
        reply = Future()
        request = Mock(return_value=reply)
        self.service.check_rate_limit("thread-1", "turn-1", request, lambda _, run: run(), lambda run: run())
        self.service.observe({"method": "turn/start", "params": {"threadId": "thread-1"}}, "input")
        reply.set_result({"result": {"data": [failed_turn()["params"]["turn"]]}})
        self.correct.assert_not_called()

    def test_load_switch_tracks_failed_accounts_across_turns_and_stops_at_limit(self):
        callbacks = deque()
        calls = []
        state = {}

        def request(method, params, *, guard=None):
            self.assertTrue(guard is None or guard())
            calls.append((method, params))
            reply = Future()
            if method == "turn/interrupt":
                state["status"] = "interrupted"
            reply.set_result({"result": {"data": [dict(state)]}})
            return reply

        selected = []

        def prepare(failed):
            selected.append(next(account for account in "abcde" if account not in failed))
            return True

        for account in "abcde":
            turn_id = f"turn-{account}"
            self.service.observe({"method": "turn/started", "params": {"threadId": "thread-1", "turnId": turn_id}})
            state.update(id=turn_id, status="inProgress")
            for _ in range(2):
                self.service.recover_load_switch("thread-1", turn_id, request,
                                                 lambda _, cb: callbacks.append(cb), callbacks.append,
                                                 lambda: True, stalled=True, failed_account=account,
                                                 prepare_backup=prepare)
            while callbacks:
                callbacks.popleft()()
        mutations = [call for call in calls if call[0] != "thread/turns/list"]
        self.assertEqual(mutations, [
            ("turn/interrupt", {"threadId": "thread-1", "turnId": "turn-a"}),
            ("turn/start", {"threadId": "thread-1", "input": []}),
            ("turn/interrupt", {"threadId": "thread-1", "turnId": "turn-b"}),
            ("turn/start", {"threadId": "thread-1", "input": []}),
            ("turn/interrupt", {"threadId": "thread-1", "turnId": "turn-c"}),
            ("turn/start", {"threadId": "thread-1", "input": []}),
            ("turn/interrupt", {"threadId": "thread-1", "turnId": "turn-d"}),
            ("turn/start", {"threadId": "thread-1", "input": []}),
        ])
        self.assertEqual(selected, list("bcde"))
        self.assertIn("上限", self.service._log.call_args.args[0])
        self.correct.assert_not_called()

    def test_load_switch_confirms_progress_on_the_continued_turn(self):
        callbacks = deque()
        failed, started = Future(), Future()
        failed.set_result({"result": {"data": [failed_turn(turn_id="old", code="rateLimitExceeded")["params"]["turn"]]}})
        started.set_result({"result": {"turn": {"id": "resumed"}}})
        request = Mock(side_effect=[failed, started])
        self.service.recover_load_switch("thread-1", "old", request,
                                         lambda _, cb: callbacks.append(cb), callbacks.append, lambda: True)
        while callbacks:
            callbacks.popleft()()
        self.service.observe_model_progress("thread-1", "other", "aa123")
        self.assertIn("thread-1", self.service._episodes)
        self.service.observe_model_progress("thread-1", "resumed", "bb456")
        self.assertNotIn("thread-1", self.service._episodes)
        self.assertIn("实际账号 bb456", self.service._log.call_args.args[0])

    def test_load_switch_recovers_confirmed_rate_limit_and_ignores_unrelated_turn(self):
        callbacks = deque()
        for latest_id, expected in (("turn-2", 1), ("turn-1", 0)):
            reply = Future()
            turn = failed_turn(turn_id=latest_id, code="rateLimitExceeded")["params"]["turn"]
            reply.set_result({"result": {"data": [turn]}})
            request = Mock(return_value=reply)
            self.service.recover_load_switch("thread-1", "turn-2", request,
                                             lambda _, cb: callbacks.append(cb), callbacks.append, lambda: True)
            while callbacks:
                callbacks.popleft()()
            self.assertEqual(sum(call.args[0] == "turn/start" for call in request.call_args_list), expected)
            self.assertFalse(any(call.args[0] == "turn/interrupt" for call in request.call_args_list))

    def test_interrupt_ack_and_goal_cleared_share_one_timer_in_either_order(self):
        for ack_first in (False, True):
            with self.subTest(ack_first=ack_first):
                service = QuotaRecoveryService(self.correct, self.send, Mock())
                service.set_enabled(True)
                timers = deque()
                running, ack = Future(), Future()
                running.set_result({"result": {"data": [{"id": "turn-a", "status": "inProgress"}]}})
                request = Mock(side_effect=[running] * 4 + [ack, Future()])
                schedule = lambda ms, cb: timers.append((ms, cb))
                service.recover_load_switch("thread-1", "turn-a", request, schedule, lambda cb: cb(),
                                            lambda: True, stalled=True)
                for _ in range(4):
                    timers.popleft()[1]()
                self.assertEqual(request.call_args.args[0], "turn/interrupt")
                if ack_first:
                    ack.set_result({"result": {}})
                service.observe({"method": "thread/goal/cleared", "params": {"threadId": "thread-1"}},
                                request=request, schedule=schedule, post=lambda cb: cb())
                if not ack_first:
                    ack.set_result({"result": {}})
                self.assertEqual(request.call_count, 5)
                delay, run = timers.popleft()
                self.assertEqual(delay, 1000)
                run()
                self.assertFalse(timers)
                self.assertEqual(request.call_count, 6)
                self.assertEqual(request.call_args.args, ("turn/start", {"threadId": "thread-1", "input": []}))

    def test_manual_input_invalidates_queued_load_switch_interrupt(self):
        callbacks = deque()
        interrupt = Future()
        turn = Future()
        turn.set_result({"result": {"data": [{"id": "turn-a", "status": "inProgress"}]}})
        request = Mock(side_effect=[turn] * 4 + [interrupt])
        self.service.recover_load_switch("thread-1", "turn-a", request,
                                         lambda _, cb: callbacks.append(cb), callbacks.append,
                                         lambda: True, stalled=True)
        while callbacks:
            callbacks.popleft()()
        self.assertEqual(request.call_args.args[0], "turn/interrupt")
        guard = request.call_args.kwargs["guard"]
        self.assertTrue(guard())
        self.service.observe({"method": "turn/start", "params": {"threadId": "thread-1"}}, "input")
        self.assertFalse(guard())
        interrupt.set_result({"result": {}})
        while callbacks:
            callbacks.popleft()()
        self.assertEqual(request.call_count, 5)

    def test_resumed_output_cancels_stall_recovery(self):
        callbacks = deque()
        request = Mock()
        event = {"method": "item/agentMessage/delta", "params": {"threadId": "thread-1", "turnId": "turn-a"}}
        self.assertFalse(self.service.accepts_protocol_event(event))
        self.service.recover_load_switch("thread-1", "turn-a", request,
                                         lambda _, cb: callbacks.append(cb), callbacks.append,
                                         lambda: True, stalled=True)
        self.assertTrue(self.service.accepts_protocol_event(event))
        self.service.observe(event)
        while callbacks:
            callbacks.popleft()()
        request.assert_not_called()


class AppServerBridgeAcceptance(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.service = AppServerMqttService()
        self.service.attached = self.service.writer_ready = True
        self.events = []
        self.service.set_protocol_callback(lambda message, direction: self.events.append((message, direction)))
        self.chunks = queue.Queue()
        self.stats = {"bytes": 0, "peak": 0, "wait": 0}
        self.sequence = Counter()
        self.writes = []
        self.raise_write = False
        self.capture_ready = asyncio.Event()
        self.loop = asyncio.get_running_loop()
        self.service._publish_peak = 0.0
        self.service._queue_peak = 0
        self.writer = SimpleNamespace(ready=True, write=self.write)

        class Client:
            session = SimpleNamespace(transitions=SimpleNamespace(is_connected=lambda: True))

            async def publish(self, *args, **kwargs):
                pass

            async def deliver_message(self):
                await asyncio.Future()

        client = Client()
        self.task = asyncio.create_task(self.service._bridge(
            client, self.writer, "codex/test", self.chunks, threading.Event(), threading.Event(),
            queue.SimpleQueue(), SimpleNamespace(running=True), OrderedDict(),
            SimpleNamespace(pid=1), 1, Mock(), self.stats, self.capture_ready, self.sequence,
        ))
        await asyncio.sleep(0.05)

    async def asyncTearDown(self):
        self.service._stop.set()
        await asyncio.wait_for(self.task, 2)

    def inject(self, message, direction="output"):
        data = (json.dumps(message, ensure_ascii=False) + "\n").encode()
        seq = self.sequence[direction]
        self.sequence[direction] += 1
        self.stats["bytes"] += len(data)
        self.chunks.put(({"kind": "bytes", "direction": direction}, data, time.monotonic(), direction, seq))
        self.capture_ready.set()

    def write(self, payload):
        if self.raise_write:
            raise RuntimeError("管道投递状态未知")
        message = json.loads(payload)
        self.writes.append(message)
        if message["method"] == "thread/turns/list":
            result = {"data": [{"id": "turn-1", "status": "failed"}]}
        else:
            result = {"turn": {"id": "turn-2"}}
        self.loop.call_soon_threadsafe(self.inject, {"id": message["id"], "result": result})

    async def test_continue_uses_confirmed_writer(self):
        future = self.service.request("turn/start", {"threadId": "thread-1", "input": []})
        result = await asyncio.wait_for(asyncio.wrap_future(future), 2)
        self.assertIn("result", result)
        self.assertEqual(len(self.writes), 1)

    async def test_toggle_guard_and_unconfirmed_writer_block_submission(self):
        future = self.service.request("thread/turns/list", {"threadId": "thread-1"}, guard=lambda: False)
        self.assertIn("error", await asyncio.wait_for(asyncio.wrap_future(future), 2))
        self.service.writer_ready = False
        self.assertIn("error", self.service.request("turn/start", {}).result())
        self.assertFalse(self.writes)

    async def test_write_failure_marks_delivery_unknown(self):
        self.raise_write = True
        future = self.service.request("thread/read", {"threadId": "thread-1"})
        result = await asyncio.wait_for(asyncio.wrap_future(future), 2)
        self.assertTrue(result["deliveryUnknown"])

class ProxyRateLimitAcceptance(unittest.TestCase):
    def test_local_503_waits_for_an_account_and_recovers_blocked_goal(self):
        thread_id, turn_id = str(uuid4()), str(uuid4())
        scheduled = deque()
        calls = []
        available = False
        turn_status = "failed"

        def request(method, params, *, guard=None):
            self.assertEqual(params["threadId"], thread_id)
            self.assertTrue(guard is None or guard())
            calls.append(method)
            reply = Future()
            result = {"data": [{"id": turn_id, "status": turn_status}]} if method == "thread/turns/list" else {
                "goal": {"threadId": thread_id, "status": "blocked" if method == "thread/goal/get" else "active"},
            }
            reply.set_result({"result": result})
            return reply

        def schedule(_, callback):
            scheduled.append(callback)

        def send(thread, **options):
            service.continue_after_quota_error(
                thread, request, schedule, lambda run: run(), lambda: True, **options,
            )

        service = QuotaRecoveryService(Mock(), send, Mock())
        service.set_enabled(True)
        addon = ProxyLoggerAddon()
        addon._round_robin_accounts = {}
        addon._get_selected_auth = Mock(return_value=("", "", ""))
        addon._track_flow = addon._cleanup_flows = Mock()

        def report(event):
            kind, thread, turn = event.split()
            self.assertEqual(kind, "AUTOLOAD_NO_CANDIDATES")
            service.check_rate_limit(thread, turn, request, schedule, lambda run: run(),
                                     has_candidate=lambda: available)

        addon._report_control_event = Mock(side_effect=report)
        flow = SimpleNamespace(id="local-503", metadata={}, request=http.Request.make(
            "POST", "https://chatgpt.com/backend-api/codex/responses", b'{"stream": true}',
            {"authorization": "Bearer token-test", "x-codex-turn-metadata": json.dumps({
                "thread_id": thread_id, "turn_id": turn_id,
            })},
        ))
        addon.request(flow)
        self.assertEqual(flow.response.status_code, 503)
        self.assertEqual(json.loads(flow.response.content)["error"]["code"], "autoload_no_candidates")
        addon._report_control_event.assert_called_once()
        report(addon._report_control_event.call_args.args[0])
        self.assertEqual(len(scheduled), 1)
        scheduled.popleft()()
        self.assertEqual(calls, [])
        available = True
        turn_status = "inProgress"
        scheduled.popleft()()
        self.assertEqual(calls, ["thread/turns/list"])
        turn_status = "failed"
        scheduled.popleft()()
        self.assertEqual(calls, ["thread/turns/list", "thread/turns/list", "thread/goal/get", "thread/goal/set"])

    def test_cooldown_accumulates_until_a_miss_and_caps_at_one_hour(self):
        now = 0
        cooldown = AuthCooldownService(clock=lambda: now)
        self.assertEqual(cooldown.hit("a"), 60)
        now = 30
        self.assertEqual(cooldown.hit("a"), 210)
        now = 700
        cooldown.miss("b")
        self.assertEqual(cooldown.hit("a"), 300)
        cooldown.miss("a")
        self.assertEqual(cooldown.remaining("a"), 300)
        self.assertEqual(cooldown.hit("a"), 360)
        for _ in range(10):
            seconds = cooldown.hit("a")
        self.assertEqual(seconds, 3600)

    def test_websocket_uses_each_request_metadata_without_reusing_old_turn(self):
        addon = ProxyLoggerAddon()
        addon._rate_limit_lock = threading.Lock()
        addon._mark_activity = addon._track_flow = Mock()
        addon._get_selected_auth = Mock(return_value=("", "", ""))
        addon._token_speed = Mock()
        addon._report_control_event = Mock()
        thread_id, turn_id = str(uuid4()), str(uuid4())
        flow = SimpleNamespace(id="ws", request=SimpleNamespace(path="/backend-api/codex/responses"),
                               websocket=SimpleNamespace(messages=[]), metadata={"rate_limit_usage_token": "token-a"})

        def receive(payload, from_client):
            flow.websocket.messages.append(SimpleNamespace(from_client=from_client, content=json.dumps(payload).encode()))
            addon.websocket_message(flow)

        error = {"type": "error", "error": {"code": "usage_limit_reached"}}
        receive({"type": "response.create", "client_metadata": {
            "x-codex-turn-metadata": json.dumps({"thread_id": thread_id, "turn_id": turn_id}),
        }}, True)
        addon._report_control_event.reset_mock()
        receive(error, False)
        addon._report_control_event.assert_called_once_with(f"RATE_LIMIT token-a {thread_id} {turn_id}")
        receive({"type": "response.create"}, True)
        receive(error, False)
        addon._report_control_event.assert_called_with("RATE_LIMIT token-a")

        for terminal in (
            {"type": "response.failed", "response": {"status": "failed"}},
            {"type": "response.cancelled"},
            {"type": "response.done", "response": {"status": "incomplete"}},
        ):
            receive({"type": "response.create"}, True)
            addon._report_control_event.reset_mock()
            receive(terminal, False)
            addon._report_control_event.assert_not_called()
        receive({"type": "response.create", "generate": False}, True)
        receive({"type": "response.completed", "response": {"id": "warmup"}}, False)
        addon._report_control_event.assert_not_called()
        receive({"type": "response.create"}, True)
        addon._report_control_event.reset_mock()
        receive({"type": "response.output_text.delta", "response_id": "ok"}, False)
        addon._report_control_event.assert_not_called()
        completed = {"type": "response.completed", "response": {"id": "ok"}}
        receive(completed, False)
        receive(completed, False)
        addon._report_control_event.assert_called_once_with("RATE_LIMIT_MISS token-a")

    def test_http_limit_and_miss_are_reported_once_after_decoding(self):
        addon = ProxyLoggerAddon()
        addon._rate_limit_lock = threading.Lock()
        addon._rate_limit_flows = {}
        addon._download_bytes = 0
        addon._mark_activity = addon._track_flow = addon._cleanup_flows = Mock()
        addon._report_traffic = Mock()
        addon._report_control_event = Mock()
        speed = addon._token_speed = ResponseTokenSpeedService(Mock(), payload_observer=addon._observe_error_payload)
        window = ProxyWindow.__new__(ProxyWindow)
        now = 0
        window._auth_cooldown = AuthCooldownService(clock=lambda: now)
        window._auth_rows_by_item = {
            key: AuthFileRow(key, f"refresh-{key}", "", access_token=f"token-{key}") for key in ("a", "b")
        }

        def respond(response, body=None, *, path="/responses", token="token-a"):
            addon._report_control_event.reset_mock()
            flow = SimpleNamespace(id=str(uuid4()), request=SimpleNamespace(path=path, headers={}),
                                   response=response, metadata={"rate_limit_usage_token": token})
            addon.responseheaders(flow)
            if body is None and callable(response.stream):
                body = response.raw_content
            if body is not None:
                flow.response.stream(body)
                flow.response.stream(b"")
                addon._report_control_event.assert_not_called()
            addon.response(flow)
            while not speed._queue.empty():
                speed._handle(*speed._queue.get_nowait())
            call = addon._report_control_event.call_args
            return call.args[0] if call else None

        error = b'data: {"type":"error","error":{"code":"rate_limit_exceeded"}}\n\n'
        sse = {"content-type": "text/event-stream"}
        self.assertEqual(respond(http.Response.make(429)), "RATE_LIMIT token-a http_429")
        addon._report_control_event.assert_called_once()
        self.assertEqual(respond(http.Response.make(200, headers=sse), error), "RATE_LIMIT token-a")
        addon._report_control_event.assert_called_once()
        completed = b'data: {"type":"response.completed","response":{"id":"ok"}}\n\n'
        self.assertEqual(respond(http.Response.make(200, headers=sse), completed), "RATE_LIMIT_MISS token-a")
        addon._report_control_event.assert_called_once()
        self.assertEqual(window._auth_cooldown.hit("a"), 60)
        for body in (
            b'data: {"type":"response.failed","response":{"status":"failed"}}\n\n',
            b'data: {"type":"response.cancelled"}\n\n',
            b'data: {"type":"response.done","response":{"status":"incomplete"}}\n\n',
            b'data: {"type":"response.created"}\n\n',
        ):
            self.assertIsNone(respond(http.Response.make(200, headers=sse), body))
        self.assertIsNone(respond(http.Response.make(204), path="/wham/usage"))
        self.assertIsNone(respond(http.Response.make(200, headers=sse), completed, path="/wham/usage"))
        self.assertIsNone(respond(http.Response.make(500, headers=sse), completed))
        self.assertEqual(respond(http.Response.make(200, b'{"object":"response","status":"completed"}',
                                                   {"content-type": "application/json"})),
                         "RATE_LIMIT_MISS token-a")
        success_b = respond(http.Response.make(200, headers=sse), completed, token="token-b")
        self.assertEqual(success_b, "RATE_LIMIT_MISS token-b")
        window._on_auth_rate_limit_miss(success_b.split()[1])
        now = 61
        self.assertEqual(window._auth_cooldown.hit("a"), 180)
        success_a = respond(http.Response.make(200, headers=sse), completed)
        self.assertEqual(success_a, "RATE_LIMIT_MISS token-a")
        window._on_auth_rate_limit_miss(success_a.split()[1])
        now = 242
        self.assertEqual(window._auth_cooldown.hit("a"), 60)


class UiQueueAcceptance(unittest.TestCase):
    def test_yields_when_callbacks_keep_arriving(self):
        window = ProxyWindow.__new__(ProxyWindow)
        window.root = Mock()
        window._closing = False
        window._ui_queue = queue.Queue()
        last_callback = Mock()
        window._post_ui(lambda: window._post_ui(last_callback))

        with patch("app.ui.proxy_window.time.monotonic", side_effect=[0, 0.020]):
            window._drain_ui_queue()

        last_callback.assert_not_called()
        window.root.after.assert_called_once_with(1, window._drain_ui_queue)
        window._drain_ui_queue()
        last_callback.assert_called_once()

    def test_leaves_queued_callbacks_when_one_closes_the_window(self):
        window = ProxyWindow.__new__(ProxyWindow)
        window.root = Mock()
        window._closing = False
        window._ui_queue = queue.Queue()
        queued = Mock()
        window._post_ui(lambda: setattr(window, "_closing", True))
        window._post_ui(queued)

        window._drain_ui_queue()

        queued.assert_not_called()
        window.root.after.assert_not_called()


class CorrectTrafficUiAcceptance(unittest.TestCase):
    def setUp(self):
        self.root = tk.Tk()
        self.root.withdraw()
        self.window = window = ProxyWindow.__new__(ProxyWindow)
        window.root = self.root
        window._closing = False
        window._ui_queue = queue.Queue()
        window._correct_traffic_button = ttk.Button(self.root, text="矫正流量")
        window._correct_traffic_refreshing = False
        window._correct_traffic_after_id = None
        window._manual_proxy_kill_pending = False
        window._auto_load_lock = threading.Lock()
        window._auto_load_enabled = True
        window._active_credential_type = CREDENTIAL_TYPE_CODEX_AUTH
        window._auto_load_target_refresh_token = "refresh-a"
        window._auto_load_target_access_token = "token-a"
        window._auto_load_target_account_id = "account-a"
        window._proxy_kill_pending_reason = ""
        window._auth_cooldown = AuthCooldownService()
        window.auto_retry_var = tk.BooleanVar(self.root, True)
        window.quota_warmup_var = tk.BooleanVar(self.root, False)
        window.service = SimpleNamespace(process=SimpleNamespace(poll=lambda: None))
        window.refresh_auth_files = Mock()
        window._sync_proxy_kill_pending_with_target = Mock()
        window._update_quota_drop_state = Mock()
        rows = [AuthFileRow("account-a", "refresh-a", "", quota="90%, 90%", access_token="token-a"),
                AuthFileRow("account-b", "refresh-b", "", quota="50%, 50%", access_token="token-b")]
        self.rows = rows

        def update_cache(quotas, *args):
            for row in rows:
                row.quota = quotas.get(row.refresh_token, "")

        window.auth_sync_service = SimpleNamespace(list_auth_rows=lambda: rows, update_usage_cache=update_cache)
        self.fetcher = Mock()
        self.fetcher.fetch.side_effect = lambda token, account: UsageFetchResult(
            quota="0%, 0%" if token == "token-a" else "80%, 90%",
            quota_refresh_time_5h="2026-11-13T00:00:00+09:00")
        window.auth_usage_service = AuthUsageService(window.auth_sync_service, self.fetcher)
        self.send = Mock()
        window.quota_recovery_service = QuotaRecoveryService(window.correct_traffic, self.send, Mock())
        window.quota_recovery_service.set_enabled(True)
        self.root.after(0, window._drain_ui_queue)

    def tearDown(self):
        self.wait_refresh()
        self.window._closing = True
        for timer in self.root.tk.call("after", "info"):
            self.root.after_cancel(timer)
        self.window.auto_retry_var = None
        self.window.quota_warmup_var = None
        self.root.destroy()
        self.window._correct_traffic_button = None
        self.window.root = None
        self.root = None
        gc.collect()

    def wait_refresh(self):
        deadline = time.monotonic() + 3
        while self.window._correct_traffic_refreshing and time.monotonic() < deadline:
            self.root.update()
            time.sleep(0.005)
        self.assertFalse(self.window._correct_traffic_refreshing)

    def test_uses_existing_countdown_without_waiting_for_disconnect_ack(self):
        self.window.quota_recovery_service.observe(failed_turn())
        self.wait_refresh()
        self.assertEqual(self.fetcher.fetch.call_count, 2)
        self.assertTrue(self.window._manual_proxy_kill_pending)
        self.assertEqual(self.window._correct_traffic_button["text"], "重置中 5")
        self.send.assert_not_called()
        # 繁忙的运行器上每次 Tk 回调都可能延后，等倒计时真正结束。
        deadline = time.monotonic() + 12
        while self.window._correct_traffic_after_id is not None and time.monotonic() < deadline:
            self.root.update()
            time.sleep(0.01)
        self.assertIsNone(self.window._correct_traffic_after_id)
        self.send.assert_called_once_with("thread-1")
        self.assertEqual(str(self.window._correct_traffic_button["state"]), "normal")

    def test_manual_correction_does_not_send_continue(self):
        self.window.correct_traffic()
        self.wait_refresh()
        self.window.root.after_cancel(self.window._correct_traffic_after_id)
        self.window._update_correct_traffic_countdown(0)
        self.send.assert_not_called()

    def test_http_429_fallback_switches_account_and_resumes_through_ui(self):
        thread_id, turn_id = str(uuid4()), str(uuid4())
        window = self.window
        reply = Future()
        reply.set_result({"result": {"data": [failed_turn(thread_id, turn_id)["params"]["turn"]]}})
        window._app_server_mqtt = SimpleNamespace(request=Mock(return_value=reply))
        addon = ProxyLoggerAddon()
        addon._rate_limit_flows = {}
        addon._rate_limit_lock = threading.Lock()
        addon._report_control_event = Mock(
            side_effect=lambda message: window._on_auth_rate_limit(*message.split()[1:]),
        )
        flow = SimpleNamespace(
            id="test-flow",
            metadata={"rate_limit_usage_token": "token-a"},
            request=SimpleNamespace(path="/backend-api/codex/responses", headers={
                "x-codex-turn-metadata": json.dumps({"thread_id": thread_id, "turn_id": turn_id}),
            }),
            response=SimpleNamespace(status_code=429, headers={}, stream=False),
        )
        addon.responseheaders(flow)
        self.assertEqual(window._auto_load_target_access_token, "token-b")
        self.assertGreater(window._auth_cooldown.remaining("account-a"), 0)
        window.root.after(1500, window.root.quit)
        window.root.mainloop()
        self.wait_refresh()
        self.assertTrue(window._manual_proxy_kill_pending)
        self.send.assert_not_called()
        window.root.after_cancel(window._correct_traffic_after_id)
        window._update_correct_traffic_countdown(0)
        self.send.assert_called_once_with(thread_id)

    def test_capacity_retry_backoff_recovers_only_the_stalled_turn(self):
        thread_id, turn_id = str(uuid4()), str(uuid4())
        window = self.window
        status = "inProgress"
        writes = []

        def request(method, params, *, guard=None):
            nonlocal status
            self.assertEqual(params["threadId"], thread_id)
            self.assertTrue(guard is None or guard())
            if method == "turn/interrupt":
                self.assertEqual(params["turnId"], turn_id)
                status = "interrupted"
            if method != "thread/turns/list":
                writes.append(method)
            reply = Future()
            reply.set_result({"result": {"data": [{"id": turn_id, "status": status}]}})
            return reply

        window._app_server_mqtt = SimpleNamespace(request=request)
        addon = ProxyLoggerAddon()
        addon._get_selected_auth = Mock(return_value=("", "", ""))
        addon._mark_activity = addon._track_flow = Mock()
        addon._token_speed = Mock()
        addon._report_control_event = lambda message: window._on_auth_rate_limit(*message.split()[1:])
        flow = SimpleNamespace(
            id="capacity-test", request=SimpleNamespace(path="/backend-api/codex/responses"),
            websocket=SimpleNamespace(messages=[]), metadata={"rate_limit_usage_token": "token-a"},
        )

        def frame(payload, from_client):
            flow.websocket.messages.append(SimpleNamespace(from_client=from_client, content=json.dumps(payload).encode()))
            addon.websocket_message(flow)

        frame({"type": "response.create", "client_metadata": {
            "x-codex-turn-metadata": json.dumps({"thread_id": thread_id, "turn_id": turn_id}),
        }}, True)
        frame({"type": "error", "error": {"code": "server_is_overloaded"}}, False)
        self.assertEqual(window._get_auto_load_target_access_token(), "token-b")
        self.assertGreater(window._auth_cooldown.remaining("account-a"), 0)
        window.root.after(6200, window.root.quit)
        window.root.mainloop()
        self.assertEqual(writes, ["turn/interrupt", "turn/start"])
        self.assertFalse(window._manual_proxy_kill_pending)

    def test_resume_submits_empty_input_without_a_user_message(self):
        reply = Future()
        reply.set_result({"result": {"goal": None}})
        self.window._app_server_mqtt = Mock()
        self.window._app_server_mqtt.request.return_value = reply
        self.window._continue_after_quota_error("thread-1")
        self.window._drain_ui_queue()
        args, _options = self.window._app_server_mqtt.request.call_args
        self.assertEqual(args, ("turn/start", {"threadId": "thread-1", "input": []}))

    def test_goal_recovery_uses_app_server_without_starting_another_turn(self):
        thread_id = "thread-1"
        goal = {"threadId": thread_id, "status": "usageLimited"}
        request = Mock()
        queried, changed = Future(), Future()
        request.side_effect = [queried, changed]
        self.window._app_server_mqtt = SimpleNamespace(request=request)
        self.window.quota_recovery_service._send = self.window._continue_after_quota_error
        self.window.quota_recovery_service.observe(failed_turn())
        self.wait_refresh()
        self.window.root.after_cancel(self.window._correct_traffic_after_id)
        self.window._update_correct_traffic_countdown(0)
        queried.set_result({"result": {"goal": goal}})
        self.window._drain_ui_queue()
        self.window.quota_recovery_service.observe({
            "method": "turn/started", "params": {"threadId": thread_id, "turn": {"id": "new-turn"}},
        })
        changed.set_result({"result": {"goal": {**goal, "status": "active"}}})
        self.window._drain_ui_queue()
        self.assertEqual([call.args for call in request.call_args_list], [
            ("thread/goal/get", {"threadId": thread_id}),
            ("thread/goal/set", {"threadId": thread_id, "status": "active"}),
        ])
        self.window.quota_recovery_service._log.assert_any_call("目标恢复后已观察到新轮次开始", thread_id)

    def test_paused_goal_is_resumed_only_when_auto_retry_is_enabled(self):
        for enabled in (True, False):
            with self.subTest(enabled=enabled):
                queried, changed = Future(), Future()
                request = Mock(side_effect=[queried, changed])
                self.window._app_server_mqtt = SimpleNamespace(request=request)
                service = self.window.quota_recovery_service
                service.set_enabled(enabled)
                self.window._continue_after_quota_error("thread-1")
                queried.set_result({"result": {"goal": {"threadId": "thread-1", "status": "paused"}}})
                self.window._drain_ui_queue()
                self.assertEqual([call.args[0] for call in request.call_args_list],
                                 ["thread/goal/get", "thread/goal/set"] if enabled else [])
                if enabled:
                    self.assertEqual(request.call_args.args[1], {"threadId": "thread-1", "status": "active"})

    def test_disabling_retry_while_goal_query_is_pending_cancels_recovery(self):
        reply = Future()
        request = Mock(return_value=reply)
        self.window._app_server_mqtt = SimpleNamespace(request=request)
        self.window._continue_after_quota_error("thread-1")
        self.window.quota_recovery_service.set_enabled(False)
        self.window.quota_recovery_service.set_enabled(True)
        reply.set_result({"result": {"goal": {"threadId": "thread-1", "status": "usageLimited"}}})
        self.window._drain_ui_queue()
        request.assert_called_once()

    def test_uncertain_goal_activation_rechecks_without_resubmitting(self):
        thread_id = "thread-1"
        replies = []
        for payload in (
            {"result": {"goal": {"threadId": thread_id, "status": "usageLimited"}}},
            {"error": {"message": "timeout"}, "deliveryUnknown": True},
            {"result": {"goal": {"threadId": thread_id, "status": "active"}}},
        ):
            reply = Future()
            reply.set_result(payload)
            replies.append(reply)
        request = Mock(side_effect=replies)
        self.window._app_server_mqtt = SimpleNamespace(request=request)
        self.window._continue_after_quota_error(thread_id)
        self.window._drain_ui_queue()
        self.assertEqual([call.args[0] for call in request.call_args_list],
                         ["thread/goal/get", "thread/goal/set", "thread/goal/get"])
        self.window.quota_recovery_service._log.assert_any_call("目标已恢复为执行状态", thread_id)


if __name__ == "__main__":
    unittest.main()
