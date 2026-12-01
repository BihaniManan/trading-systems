"""Demo: several concurrent producers hammer the executor with placements,
modifications and cancellations; afterwards the exchange's CSV log is checked.

    python -m order_executor
    python -m order_executor --producers 8 --actions 50 --latency-ms 150
"""

import argparse
import asyncio
import logging
import random
import time
from decimal import Decimal
from pathlib import Path

from order_executor.domain import ActionOutcome, ActionResult, ActionType, Side
from order_executor.exchange import SimulatedExchange
from order_executor.executor import OrderExecutor
from order_executor.rate_limiter import SlidingWindowRateLimiter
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


async def run(args: argparse.Namespace) -> int:
    window_s = args.window + args.safety_margin_ms / 1000
    exchange = SimulatedExchange(
        args.output, latency_s=(0, args.latency_ms / 1000), seed=args.seed
    )
    limiter = SlidingWindowRateLimiter(limit=args.limit, window_s=window_s)
    rng = random.Random(args.seed)

    started = time.perf_counter()
    async with OrderExecutor(exchange, limiter) as executor:
        batches = await asyncio.gather(*(
            producer(f"p{n}", executor, args.actions, random.Random(rng.random()))
            for n in range(args.producers)
        ))
        submitted = time.perf_counter() - started
        print(f"{args.producers} producers submitted {sum(map(len, batches))} actions "
              f"in {submitted:.2f}s; {executor.queued} waiting in the queue\n")
        results = await asyncio.gather(*(f for batch in batches for f in batch))
    elapsed = time.perf_counter() - started

    rows = read_log(args.output)
    times = [float(r["elapsed_s"]) for r in rows]
    worst = max_in_any_window(times, args.window)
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
    print(f"Busiest rolling {args.window:g}s window in {args.output}: {worst} actions "
          f"(limit {args.limit}) -> {'OK' if worst <= args.limit else 'VIOLATION'}")
    return 0 if worst <= args.limit else 1


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m order_executor", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--producers", type=int, default=5)
    parser.add_argument("--actions", type=int, default=30, help="actions per producer")
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--window", type=float, default=1.0, help="seconds")
    parser.add_argument("--safety-margin-ms", type=float, default=2.0,
                        help="added to the limiter window; see README")
    parser.add_argument("--latency-ms", type=float, default=50, help="max simulated ack latency")
    parser.add_argument("--output", type=Path, default=Path("output/exchange_actions.csv"))
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING)
    raise SystemExit(asyncio.run(run(args)))


if __name__ == "__main__":
    main()
