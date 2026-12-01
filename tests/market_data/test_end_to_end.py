"""Full module over a real local WebSocket: publisher with every fault switched on,
consumer, strategies and CSV, plus a graceful shutdown."""

import asyncio
import csv
from datetime import timedelta
from decimal import Decimal

from market_data.pipeline import MarketDataPipeline, PipelineConfig
from market_data.publisher.server import FaultConfig, FeedPublisher
from market_data.publisher.tick_generator import DEFAULT_PRICES, ExchangeClock, TickGenerator
from market_data.storage.candle_csv_writer import FIELDS
from market_data.strategies.moving_average import MovingAverageCrossStrategy


def test_ingest_distribute_aggregate_persist_and_shut_down(tmp_path):
    output = tmp_path / "candles.csv"

    async def scenario():
        publisher = FeedPublisher(
            TickGenerator(DEFAULT_PRICES, seed=7),
            ExchangeClock(speed=60),  # one exchange minute per wall-clock second
            ticks_per_second=200,
            faults=FaultConfig(duplicate_rate=0.05, out_of_order_rate=0.05,
                               malformed_rate=0.05, disconnect_every=1.0),
            seed=7,
        )
        ready = asyncio.Event()
        publisher_task = asyncio.create_task(publisher.run("127.0.0.1", 0, ready))
        await ready.wait()

        strategies = [
            MovingAverageCrossStrategy("infy", ["INFY"], window=5),
            MovingAverageCrossStrategy("banks", ["HDFCBANK", "TCS"], window=5),
        ]
        pipeline = MarketDataPipeline(
            PipelineConfig(
                feed_url=f"ws://127.0.0.1:{publisher.port}",
                candle_instruments=list(DEFAULT_PRICES),
                output_path=output,
                allowed_lateness=timedelta(seconds=2),
            ),
            strategies,
        )
        stop = asyncio.Event()
        asyncio.get_running_loop().call_later(3.5, stop.set)
        await pipeline.run(stop)
        publisher_task.cancel()
        return pipeline, strategies

    pipeline, strategies = asyncio.run(scenario())

    stats = pipeline.stats
    assert stats.invalid > 0 and stats.duplicates > 0  # faults were seen and handled
    assert pipeline.feed.connections >= 2  # reconnected after forced disconnects
    assert all(s.ticks_seen > 0 for s in strategies)

    with output.open(newline="") as f:
        rows = list(csv.reader(f))
    assert rows[0] == FIELDS
    candles = rows[1:]
    assert len(candles) == stats.candles_completed >= 8
    for _instrument, _start, o, h, low, c, volume, trades in candles:
        o, h, low, c = map(Decimal, (o, h, low, c))
        assert low <= min(o, c) and max(o, c) <= h
        assert int(volume) > 0 and int(trades) > 0
    keys = [(r[0], r[1]) for r in candles]
    assert len(keys) == len(set(keys))  # each instrument-minute written once
