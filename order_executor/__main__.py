"""COMMAND LINE — parses arguments, builds the config, runs the demo. No logic here.

    python -m order_executor
    python -m order_executor --producers 8 --actions 50 --latency-ms 300
"""

import argparse
import asyncio
import logging
from pathlib import Path

from order_executor import demo
from order_executor.config import ExecutorConfig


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

    config = ExecutorConfig(
        limit=args.limit,
        window_s=args.window,
        safety_margin_s=args.safety_margin_ms / 1000,
        exchange_log_path=args.output,
        ack_latency_s=(0.0, args.latency_ms / 1000),
        seed=args.seed,
    )
    raise SystemExit(asyncio.run(demo.run(config, args.producers, args.actions)))


if __name__ == "__main__":
    main()
