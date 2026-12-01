"""Simulated exchange: records every action it receives, with a timestamp, in a CSV.

It deliberately does nothing else (as the brief asks), so its log is an
independent record that the tests and the demo use to check the rate limit.

CSV schema:
    seq,received_at_utc,elapsed_s,action,order_id,symbol,side,quantity,price
`elapsed_s` is seconds since the exchange started, from the same high-resolution
monotonic clock as the limiter; it is what the rolling-window check uses.
`received_at_utc` is wall-clock time for humans.

`send()` is synchronous: it timestamps and records the request immediately (like
writing it to a socket) and returns a future for the acknowledgement, which
arrives after a simulated latency. The caller never has to wait for the ack to
send the next action.
"""

import asyncio
import csv
import random
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import TextIO

from order_executor.domain import OrderAction

FIELDS = [
    "seq", "received_at_utc", "elapsed_s", "action", "order_id", "symbol", "side", "quantity",
    "price",
]


def action_to_row(seq: int, elapsed_s: float, wall: datetime, action: OrderAction) -> list:
    """Mapper from a received action to a CSV row."""
    return [
        seq,
        wall.isoformat(timespec="microseconds").replace("+00:00", "Z"),
        f"{elapsed_s:.6f}",
        action.action_type.value,
        action.order_id,
        action.symbol or "",
        action.side.value if action.side else "",
        "" if action.quantity is None else action.quantity,
        "" if action.price is None else action.price,
    ]


class SimulatedExchange:
    def __init__(
        self,
        log_path: Path,
        latency_s: tuple[float, float] = (0.0, 0.0),
        clock: Callable[[], float] = time.perf_counter,
        seed: int | None = None,
    ) -> None:
        self.log_path = log_path
        self._latency = latency_s
        self._clock = clock
        self._random = random.Random(seed)
        self._file: TextIO | None = None
        self._writer = None
        self._started = 0.0
        self._seq = 0

    @property
    def received(self) -> int:
        return self._seq

    def open(self) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        # A fresh log per run: it is the record of exactly this run's dispatches.
        self._file = self.log_path.open("w", newline="", encoding="utf-8")
        self._writer = csv.writer(self._file, lineterminator="\n")
        self._writer.writerow(FIELDS)
        self._started = self._clock()

    def close(self) -> None:
        if self._file is not None:
            self._file.flush()
            self._file.close()
            self._file = None

    def send(self, action: OrderAction) -> asyncio.Future[float]:
        received = self._clock()
        self._seq += 1
        # One small buffered write per action (at most ~10/s): cheap enough to do
        # inline; flushing keeps the log complete even if the process dies.
        row = action_to_row(self._seq, received - self._started, datetime.now(UTC), action)
        self._writer.writerow(row)
        self._file.flush()

        loop = asyncio.get_running_loop()
        ack: asyncio.Future[float] = loop.create_future()
        delay = self._random.uniform(*self._latency)
        if delay <= 0:
            ack.set_result(received)
        else:
            loop.call_later(delay, _resolve, ack, received)
        return ack


def _resolve(future: asyncio.Future, value: float) -> None:
    if not future.done():
        future.set_result(value)
