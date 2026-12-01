"""[3] SERVICE — strict rolling-window rate limiter: at most `limit` permits in ANY
`window` seconds.

Called by: services/dispatch_service.py (once per action, right before sending)

Algorithm: sliding-window log
    Keep the times of the last `limit` permits. A new permit is allowed only when
    the oldest of them is at least `window` old. So any two permits that are
    `limit` apart in the log are at least `window` apart in time, and no window
    of length `window` can ever contain `limit + 1` permits. Memory is O(limit).

    A token bucket is NOT strict enough here: with capacity 10 and refill 10/s it
    allows 10 actions at t=0.0 and roughly 10 more at t=0.99, i.e. ~20 in one
    rolling second. A fixed per-second counter has the same boundary problem.

Concurrency
    An asyncio.Lock serialises callers, so two callers can never both see the
    same free slot. asyncio.Lock wakes waiters in FIFO order, so permits are
    granted fairly in arrival order. A caller that must wait sleeps exactly until
    the oldest permit leaves the window: no polling, no busy loop.

Clock
    time.perf_counter: monotonic (never jumps with NTP or DST) and high
    resolution on every platform. On Windows before Python 3.13, time.monotonic
    ticks only every ~15.6 ms, which is too coarse to enforce a 1-second window
    exactly.
"""

import asyncio
import time
from collections import deque
from collections.abc import Awaitable, Callable


class SlidingWindowRateLimiter:
    def __init__(
        self,
        limit: int,
        window_s: float,
        clock: Callable[[], float] = time.perf_counter,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if limit < 1 or window_s <= 0:
            raise ValueError("limit must be >= 1 and window_s > 0")
        self.limit = limit
        self.window_s = window_s
        self._clock = clock
        self._sleep = sleep
        self._grants: deque[float] = deque(maxlen=limit)
        self._lock = asyncio.Lock()

    async def acquire(self) -> float:
        """Waits for a permit and returns the time it was granted."""
        async with self._lock:
            while True:
                now = self._clock()
                if len(self._grants) < self.limit:
                    break
                wait = self._grants[0] + self.window_s - now
                if wait <= 0:
                    break
                # The event loop may wake us a hair early; the loop re-checks.
                await self._sleep(wait)
            self._grants.append(now)  # maxlen drops the oldest automatically
            return now

    def used(self) -> int:
        """Permits granted inside the current window (for monitoring)."""
        cutoff = self._clock() - self.window_s
        return sum(1 for t in self._grants if t > cutoff)
