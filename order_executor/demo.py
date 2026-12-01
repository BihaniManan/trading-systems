"""DEMO — concurrent producers send placements, modifications and cancellations;
afterwards the exchange's own CSV log is checked against the limit.

Called by: __main__.py
Uses:      app.build_executor (the public API only, like any real producer would)
"""

import asyncio
import random
import time
from decimal import Decimal

from order_executor.api.order_executor import OrderExecutor
from order_executor.app import build_executor
from order_executor.config import ExecutorConfig
from order_executor.domain.models import ActionOutcome, ActionResult, ActionType, Side
from order_executor.verification import max_in_any_window, per_second, read_log

SYMBOLS = ["INFY", "TCS", "RELIANCE", "HDFCBANK"]


async def producer(
    name: str, executor: OrderExecutor, actions: int, rng: random.Random
) -> list[asyncio.Future[ActionResult]]:
    """Submits a random mix of actions without waiting for them to be dispatched.

    Like a real strategy, it modifies or cancels only orders that are already live
    at the exchange (their PLACE has been acknowledged).
    """
    futures: list[asyncio.Future[ActionResult]] = []
    placements: dict[str, asyncio.Future[ActionResult]] = {}
    for i in range(actions):
        live = [oid for oid, f in placements.items() if f.done()]
        kind = rng.choices(["place", "modify", "cancel"], weights=[4, 3, 3])[0]
        if kind == "place" or not live:
            order_id = f"{name}-{i}"
            placements[order_id] = await executor.place(
                order_id, rng.choice(SYMBOLS), rng.choice(list(Side)),
                quantity=rng.randint(1, 100), price=Decimal(rng.randint(1000, 4000)),
            )
            futures.append(placements[order_id])
        elif kind == "modify":
            order_id = rng.choice(live)
            futures.append(await executor.modify(order_id, price=Decimal(rng.randint(1000, 4000))))
        else:
            order_id = rng.choice(live)
            del placements[order_id]
            futures.append(await executor.cancel(order_id))
        await asyncio.sleep(rng.uniform(0, 0.15))  # producers interleave
    return futures


async def run(config: ExecutorConfig, producers: int, actions_per_producer: int) -> int:
    """Runs the producers, then checks the exchange's CSV log. Returns 0 if the limit held."""
    rng = random.Random(config.seed)
    started = time.perf_counter()
    async with build_executor(config) as executor:
        batches = await asyncio.gather(*(
            producer(f"p{n}", executor, actions_per_producer, random.Random(rng.random()))
            for n in range(producers)
        ))
        submitted = time.perf_counter() - started
        print(f"{producers} producers submitted {sum(map(len, batches))} actions "
              f"in {submitted:.2f}s; {executor.queued} waiting in the queue\n")
        results = await asyncio.gather(*(f for batch in batches for f in batch))
    elapsed = time.perf_counter() - started

    rows = read_log(config.exchange_log_path)
    times = [float(r["elapsed_s"]) for r in rows]
    worst = max_in_any_window(times, config.window_s)
    sent = [r for r in results if r.outcome is ActionOutcome.SENT]
    waits = [r.queued_for_s for r in sent]
    by_type = {t.value: sum(r.action.action_type is t for r in sent) for t in ActionType}

    print("First seconds at the exchange:")
    for second, counts in per_second(rows)[:5]:
        detail = ", ".join(f"{t} {counts[t]}" for t in ("PLACE", "MODIFY", "CANCEL"))
        print(f"  [{second:>3}s, {second + 1:>3}s)  {sum(counts.values()):>2} actions  ({detail})")
    print()
    print(f"Sent to exchange : {len(rows)}  {by_type}")
    print(f"Withdrawn locally: {sum(r.outcome is not ActionOutcome.SENT for r in results)} "
          "(order cancelled before it was sent, so no exchange action was needed)")
    print(f"Dispatch span    : {times[-1] - times[0]:.2f}s from first to last action "
          f"(total run {elapsed:.2f}s)")
    if waits:
        print(f"Queue wait       : avg {sum(waits) / len(waits):.2f}s, max {max(waits):.2f}s")
    verdict = "OK" if worst <= config.limit else "VIOLATION"
    print(f"Busiest rolling {config.window_s:g}s window in {config.exchange_log_path}: "
          f"{worst} actions (limit {config.limit}) -> {verdict}")
    return 0 if worst <= config.limit else 1
