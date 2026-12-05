import math
import time


class AuthCooldownService:
    """账号限流状态仅保存在内存，使用单调时钟倒计时。"""

    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self._states = {}
        self._upstream_until = {}

    @staticmethod
    def key(row):
        return row.account_id or row.refresh_token

    def hit(self, key, *, upstream=True):
        if upstream:
            self.hold_upstream(key, 60)
        return self._hit(key)

    def hold_upstream(self, key, seconds):
        self._upstream_until[key] = max(self._upstream_until.get(key, 0), self._clock() + seconds)

    def upstream_remaining(self, key):
        return max(0, math.ceil(self._upstream_until.get(key, 0) - self._clock()))

    def _hit(self, key):
        now = self._clock()
        until, count = self._states.get(key, (now, 0))
        penalty = (2 * count + 1) * 60
        seconds = min(3600, max(0, until - now) + penalty)
        self._states[key] = (now + seconds, count + 1)
        return math.ceil(seconds)

    def miss(self, key):
        if key in self._states:
            until, _ = self._states[key]
            self._states[key] = (until, 0)

    def hit_timeout(self, key, started_at):
        previous = self._states.get(key)
        if previous is not None and min(started_at, self._clock()) < previous[0]:
            return None
        return self._hit(key)

    def remaining(self, key):
        return max(0, math.ceil(self._states.get(key, (0, 0))[0] - self._clock()))
