"""Executor + simulated exchange, judged by the exchange's own CSV log.

A 0.2 s window keeps the tests fast; the logic is identical for 1 s."""

import asyncio
import random
import time
from decimal import Decimal

import pytest

from order_executor.app import build_executor
from order_executor.config import ExecutorConfig
from order_executor.domain.errors import (
    DuplicateOrderError,
    ExecutorClosedError,
    InvalidRequestError,
    OrderClosedError,
    UnknownOrderError,
)
from order_executor.domain.models import ActionOutcome, Side
from order_executor.mappers.action_mapper import CSV_HEADER
from order_executor.verification import max_in_any_window, read_log

LIMIT, WINDOW = 10, 0.2


def make_executor(tmp_path, latency=(0.0, 0.0)):
    return build_executor(ExecutorConfig(
        limit=LIMIT, window_s=WINDOW, exchange_log_path=tmp_path / "exchange.csv",
        ack_latency_s=latency, seed=1,
    ))


def log_rows(tmp_path):
    return read_log(tmp_path / "exchange.csv")


async def place(executor, order_id):
    return await executor.place(order_id, "INFY", Side.BUY, quantity=1, price=Decimal("1500"))


def test_mixed_actions_from_concurrent_producers_share_one_limit(tmp_path):
    async def producer(executor, name, rng):
        futures, live = [], []
        for i in range(30):
            choice = rng.random()
            if choice < 0.4 or not live:
                order_id = f"{name}-{i}"
                live.append(order_id)
                futures.append(await place(executor, order_id))
                await futures[-1]  # wait until live, so modify/cancel go to the exchange
            elif choice < 0.7:
                futures.append(await executor.modify(rng.choice(live), price=Decimal("1501")))
            else:
                futures.append(await executor.cancel(live.pop()))
        return futures

    async def scenario():
        async with make_executor(tmp_path) as executor:
            batches = await asyncio.gather(
                *(producer(executor, f"p{n}", random.Random(n)) for n in range(6))
            )
            return await asyncio.gather(*(f for b in batches for f in b))

    results = asyncio.run(scenario())

    rows = log_rows(tmp_path)
    assert len(rows) == len(results) == 180
    assert {r["action"] for r in rows} == {"PLACE", "MODIFY", "CANCEL"}
    assert max_in_any_window([float(r["elapsed_s"]) for r in rows], WINDOW) <= LIMIT


def test_actions_of_one_order_reach_the_exchange_in_submission_order(tmp_path):
    async def scenario():
        async with make_executor(tmp_path) as executor:
            for i in range(25):  # back the queue up first
                await place(executor, f"filler-{i}")
            await place(executor, "X")
            first = await executor.modify("X", quantity=2)
            second = await executor.modify("X", quantity=3)
            await asyncio.gather(first, second)  # X is now live
            await executor.cancel("X")

    asyncio.run(scenario())

    x_rows = [r for r in log_rows(tmp_path) if r["order_id"] == "X"]
    assert [(r["action"], r["quantity"]) for r in x_rows] == [
        ("PLACE", "1"), ("MODIFY", "2"), ("MODIFY", "3"), ("CANCEL", ""),
    ]


def test_cancelling_an_unsent_order_withdraws_it_without_using_the_limit(tmp_path):
    async def scenario():
        async with make_executor(tmp_path) as executor:
            for i in range(20):  # X will be stuck behind these
                await place(executor, f"filler-{i}")
            placed = await place(executor, "X")
            modified = await executor.modify("X", price=Decimal("1490"))
            cancelled = await executor.cancel("X")
            return await asyncio.gather(placed, modified, cancelled), executor.withdrawn

    (placed, modified, cancelled), withdrawn = asyncio.run(scenario())

    assert placed.outcome is ActionOutcome.WITHDRAWN
    assert modified.outcome is ActionOutcome.WITHDRAWN
    assert cancelled.outcome is ActionOutcome.CANCELLED_LOCALLY
    assert withdrawn == 2
    assert all(r["order_id"] != "X" for r in log_rows(tmp_path))
    assert len(log_rows(tmp_path)) == 20  # 3 actions of budget saved


def test_invalid_actions_are_rejected_locally_and_cost_nothing(tmp_path):
    async def scenario():
        async with make_executor(tmp_path) as executor:
            await (await place(executor, "A"))
            with pytest.raises(UnknownOrderError):
                await executor.modify("nope", quantity=5)
            with pytest.raises(DuplicateOrderError):
                await place(executor, "A")
            await (await executor.cancel("A"))
            with pytest.raises(OrderClosedError):
                await executor.cancel("A")
            with pytest.raises(OrderClosedError):
                await executor.modify("A", quantity=5)
            with pytest.raises(InvalidRequestError):
                await executor.place("B", "INFY", Side.BUY, quantity=0)
            with pytest.raises(InvalidRequestError):
                await executor.place("C", "INFY", Side.BUY, quantity=1, price=Decimal("-1"))
            with pytest.raises(InvalidRequestError):
                await executor.modify("A")  # nothing to change

    asyncio.run(scenario())

    assert [r["action"] for r in log_rows(tmp_path)] == ["PLACE", "CANCEL"]


def test_slow_exchange_does_not_slow_down_dispatching(tmp_path):
    async def scenario():
        async with make_executor(tmp_path, latency=(0.5, 0.5)) as executor:
            started = time.perf_counter()
            futures = [await place(executor, f"o{i}") for i in range(30)]
            await asyncio.gather(*futures)
            return time.perf_counter() - started

    elapsed = asyncio.run(scenario())

    # Limit alone: 3 windows of 0.2 s, plus 0.5 s for the last ack. Waiting for each
    # ack before the next send would take 30 x 0.5 = 15 s.
    assert elapsed < 1.5
    times = [float(r["elapsed_s"]) for r in log_rows(tmp_path)]
    assert max_in_any_window(times, WINDOW) <= LIMIT


def test_close_sends_everything_already_queued_then_refuses_new_work(tmp_path):
    async def scenario():
        executor = make_executor(tmp_path)
        await executor.start()
        futures = [await place(executor, f"o{i}") for i in range(25)]
        await executor.close()
        with pytest.raises(ExecutorClosedError):
            await place(executor, "late")
        return futures

    futures = asyncio.run(scenario())

    assert all(f.result().outcome is ActionOutcome.SENT for f in futures)
    rows = (tmp_path / "exchange.csv").read_text().splitlines()
    assert rows[0] == ",".join(CSV_HEADER)
    assert len(rows) == 26
