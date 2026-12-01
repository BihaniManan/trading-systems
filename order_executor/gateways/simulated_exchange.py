"""GATEWAY — a local simulated exchange that only records what it receives.

Called by: services/dispatch_service.py
Calls:     repositories/action_log_repository.py

As the brief asks, it does nothing but record each request with its timestamp,
then acknowledge it after a simulated latency. Its CSV log is an independent
record used by the demo and the tests to check the rate limit.
"""

import asyncio
import random
import time
from collections.abc import Callable
from datetime import UTC, datetime

from order_executor.domain.models import OrderAction
from order_executor.repositories.action_log_repository import CsvActionLogRepository


class SimulatedExchange:
    def __init__(
        self,
        log: CsvActionLogRepository,
        ack_latency_s: tuple[float, float] = (0.0, 0.0),
        clock: Callable[[], float] = time.perf_counter,
        seed: int | None = None,
    ) -> None:
        self._log = log
        self._latency = ack_latency_s
        self._clock = clock
        self._random = random.Random(seed)
        self._started = 0.0

    @property
    def received(self) -> int:
        return self._log.rows

    def open(self) -> None:
        self._log.open()
        self._started = self._clock()

    def close(self) -> None:
        self._log.close()

    def send(self, action: OrderAction) -> asyncio.Future[float]:
        received = self._clock()
        self._log.record(received - self._started, datetime.now(UTC), action)

        ack: asyncio.Future[float] = asyncio.get_running_loop().create_future()
        delay = self._random.uniform(*self._latency)
        if delay <= 0:
            ack.set_result(received)
        else:
            asyncio.get_running_loop().call_later(delay, _resolve, ack, received)
        return ack


def _resolve(future: asyncio.Future, value: float) -> None:
    if not future.done():
        future.set_result(value)
