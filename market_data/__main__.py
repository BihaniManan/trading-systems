"""COMMAND LINE — parses arguments, builds the config, starts the app. No logic here.

    python -m market_data publisher   # local exchange feed on ws://127.0.0.1:8765
    python -m market_data consumer    # ingest, distribute to strategies, write candles
    python -m market_data demo        # both in one process, over a real local socket

Stop any of them with Ctrl+C; the consumer flushes candles before exiting.
"""

import argparse
import asyncio
import contextlib
import logging
import signal
from datetime import timedelta
from pathlib import Path

from market_data.app import MarketDataApp
from market_data.config import MarketDataConfig
from market_data.publisher.feed_server import FaultConfig, FeedPublisher
from market_data.publisher.tick_generator import DEFAULT_PRICES, ExchangeClock, TickGenerator
from market_data.strategies.moving_average import MovingAverageCrossStrategy

logger = logging.getLogger("market_data")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m market_data", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-v", "--verbose", action="store_true", help="also log strategy signals")
    sub = parser.add_subparsers(dest="command", required=True)

    def publisher_options(p: argparse.ArgumentParser) -> None:
        p.add_argument("--ticks-per-second", type=float, default=50)
        p.add_argument("--speed", type=float, default=1.0,
                       help="exchange-time speed-up (30 = one candle every 2 s)")
        p.add_argument("--duplicate-rate", type=float, default=0.02)
        p.add_argument("--out-of-order-rate", type=float, default=0.02)
        p.add_argument("--malformed-rate", type=float, default=0.01)
        p.add_argument("--disconnect-every", type=float, default=0,
                       help="drop all clients every N seconds (0 = never)")
        p.add_argument("--seed", type=int, default=None)

    def consumer_options(p: argparse.ArgumentParser) -> None:
        p.add_argument("--instruments", default=",".join(DEFAULT_PRICES),
                       help="instruments to build candles for")
        p.add_argument("--output", type=Path, default=Path("output/candles.csv"))
        p.add_argument("--lateness-ms", type=int, default=2000,
                       help="how late (in exchange time) an out-of-order tick may arrive")

    pub = sub.add_parser("publisher", help="run the local WebSocket feed")
    pub.add_argument("--host", default="127.0.0.1")
    pub.add_argument("--port", type=int, default=8765)
    publisher_options(pub)

    con = sub.add_parser("consumer", help="consume the feed")
    con.add_argument("--url", default="ws://127.0.0.1:8765")
    consumer_options(con)

    demo = sub.add_parser("demo", help="publisher + consumer in one process")
    demo.add_argument("--duration", type=float, default=0, help="seconds to run (0 = until Ctrl+C)")
    publisher_options(demo)
    consumer_options(demo)
    demo.set_defaults(speed=30.0, disconnect_every=8.0)
    return parser


def build_publisher(args: argparse.Namespace) -> FeedPublisher:
    return FeedPublisher(
        TickGenerator(DEFAULT_PRICES, seed=args.seed),
        ExchangeClock(speed=args.speed),
        ticks_per_second=args.ticks_per_second,
        faults=FaultConfig(
            duplicate_rate=args.duplicate_rate,
            out_of_order_rate=args.out_of_order_rate,
            malformed_rate=args.malformed_rate,
            disconnect_every=args.disconnect_every,
        ),
        seed=args.seed,
    )


def build_app(args: argparse.Namespace, url: str) -> MarketDataApp:
    instruments = [s.strip().upper() for s in args.instruments.split(",") if s.strip()]
    strategies = [
        # Two strategies with overlapping interests share one upstream connection.
        MovingAverageCrossStrategy("sma-fast", instruments[:2], window=10),
        MovingAverageCrossStrategy("sma-slow", instruments[1:], window=50),
    ]
    config = MarketDataConfig(
        feed_url=url,
        candle_instruments=tuple(instruments),
        output_path=args.output,
        allowed_lateness=timedelta(milliseconds=args.lateness_ms),
    )
    return MarketDataApp(config, strategies)


def stop_on_signals(stop: asyncio.Event) -> None:
    """SIGINT/SIGTERM set `stop`. Windows has no loop signal handlers; there Ctrl+C
    cancels the main task instead, and the app's `finally` still runs."""
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(sig, stop.set)


async def run_publisher(args: argparse.Namespace) -> None:
    await build_publisher(args).run(args.host, args.port)


async def run_consumer(args: argparse.Namespace) -> None:
    stop = asyncio.Event()
    stop_on_signals(stop)
    await build_app(args, args.url).run(stop)


async def run_demo(args: argparse.Namespace) -> None:
    stop = asyncio.Event()
    stop_on_signals(stop)
    publisher = build_publisher(args)
    ready = asyncio.Event()
    publisher_task = asyncio.create_task(publisher.run("127.0.0.1", 0, ready))
    await ready.wait()
    if args.duration > 0:
        asyncio.get_running_loop().call_later(args.duration, stop.set)
    try:
        await build_app(args, f"ws://127.0.0.1:{publisher.port}").run(stop)
    finally:
        publisher_task.cancel()


def main() -> None:
    args = build_parser().parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )
    logging.getLogger("websockets").setLevel(logging.WARNING)
    runner = {"publisher": run_publisher, "consumer": run_consumer, "demo": run_demo}
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(runner[args.command](args))


if __name__ == "__main__":
    main()
