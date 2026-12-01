import math
import time


class AuthCooldownService:
    """账号限流状态仅保存在内存，使用单调时钟倒计时。"""

    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self._states = {}

    @staticmethod
    def key(row):
        return row.account_id or row.refresh_token

    def hit(self, key):
        now = self._clock()
        until, count = self._states.get(key, (now, 0))
        penalty = (2 * count + 1) * 60
        seconds = min(3600, max(0, until - now) + penalty)
        self._states[key] = (now + seconds, count + 1)
        return math.ceil(seconds)

    def miss(self, key):
        until, _ = self._states.get(key, (0, 0))
        if until > self._clock():
            self._states[key] = (until, 0)
        else:
            self._states.pop(key, None)

    def remaining(self, key):
        return max(0, math.ceil(self._states.get(key, (0, 0))[0] - self._clock()))
