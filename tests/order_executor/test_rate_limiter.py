import asyncio
import time

import pytest

from order_executor.services.rate_limiter import SlidingWindowRateLimiter
from order_executor.verification import max_in_any_window


class FakeClock:
    """Deterministic time: sleeping just moves the clock forward."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.now += seconds
        await asyncio.sleep(0)  # still yield, so other tasks interleave


def test_eleventh_action_waits_for_the_next_window():
    clock = FakeClock()
    limiter = SlidingWindowRateLimiter(10, 1.0, clock=clock, sleep=clock.sleep)

    async def scenario():
        return [await limiter.acquire() for _ in range(25)]

    grants = asyncio.run(scenario())

    assert grants == [0.0] * 10 + [1.0] * 10 + [2.0] * 5


def test_concurrent_callers_cannot_bypass_the_limit_and_are_served_fifo():
    clock = FakeClock()
    limiter = SlidingWindowRateLimiter(10, 1.0, clock=clock, sleep=clock.sleep)
    order: list[int] = []

    async def caller(i: int) -> float:
        granted = await limiter.acquire()
        order.append(i)
        return granted

    async def scenario():
        return await asyncio.gather(*(caller(i) for i in range(57)))

    grants = asyncio.run(scenario())

    assert max_in_any_window(grants, 1.0) == 10
    assert order == list(range(57))  # first come, first served
    assert max(grants) == 5.0  # 57 actions need exactly 6 windows: no wasted capacity


def test_limit_holds_in_real_time_under_concurrent_load():
    limiter = SlidingWindowRateLimiter(10, 0.2)

    async def scenario():
        started = time.perf_counter()
        grants = await asyncio.gather(*(limiter.acquire() for _ in range(45)))
        return grants, time.perf_counter() - started

    grants, elapsed = asyncio.run(scenario())

    assert max_in_any_window(grants, 0.2) <= 10
    assert 0.8 <= elapsed < 1.2  # 45 actions = 5 windows of 0.2 s, no busy waiting


def test_invalid_configuration_is_rejected():
    with pytest.raises(ValueError):
        SlidingWindowRateLimiter(0, 1.0)


def test_window_check_treats_exactly_one_window_apart_as_separate():
    assert max_in_any_window([0.0, 1.0], 1.0) == 1
    assert max_in_any_window([0.0, 0.999], 1.0) == 2
    assert max_in_any_window([], 1.0) == 0
