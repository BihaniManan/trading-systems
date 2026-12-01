"""Composition root and lifecycle of the consumer side.

Per message (all synchronous, no awaits, so the socket reader is never blocked):

    FeedClient (transport)
      -> parse_tick         handler: parse + validate, or count as invalid
      -> DuplicateFilter    drop exact replays
      -> TickBus.publish    fan out to strategy queues (never blocks)
      -> CandleAggregator   update candles; get any that just completed
      -> candle queue       handed to the writer task

Background tasks: the feed client, one task per strategy, the CSV writer, and a
periodic stats logger.

Shutdown order matters, so nothing is lost:
    1. stop the feed (no new ticks)
    2. flush still-open candles from the aggregator into the queue
    3. let the writer drain the queue, then fsync and close the file
    4. stop strategies
"""

import asyncio
import contextlib
import logging
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

from market_data.candles.aggregator import CandleAggregator
from market_data.distribution.tick_bus import Subscription, TickBus
from market_data.domain import CANDLE_INTERVAL, Candle
from market_data.ingestion.duplicate_filter import DuplicateFilter
from market_data.ingestion.feed_client import FeedClient
from market_data.ingestion.tick_parser import InvalidTickError, parse_tick
from market_data.storage.candle_csv_writer import CandleCsvWriter
from market_data.strategies.base import Strategy, run_strategy

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PipelineConfig:
    feed_url: str
    candle_instruments: list[str]
    output_path: Path
    allowed_lateness: timedelta = timedelta(seconds=2)
    strategy_queue_capacity: int = 1_000
    stats_interval_s: float = 10.0


@dataclass
class PipelineStats:
    received: int = 0
    invalid: int = 0
    duplicates: int = 0
    candles_completed: int = 0


class MarketDataPipeline:
    def __init__(self, config: PipelineConfig, strategies: list[Strategy]) -> None:
        self._config = config
        self.stats = PipelineStats()
        self.strategies = strategies
        self.bus = TickBus()
        self._subscriptions: list[tuple[Strategy, Subscription]] = [
            (s, self.bus.subscribe(s.name, s.instruments, config.strategy_queue_capacity))
            for s in strategies
        ]
        self.aggregator = CandleAggregator(allowed_lateness=config.allowed_lateness)
        self._dedup = DuplicateFilter(retention=CANDLE_INTERVAL + config.allowed_lateness)
        self._candle_queue: asyncio.Queue[list[Candle] | None] = asyncio.Queue()
        self.writer = CandleCsvWriter(config.output_path)
        self._candle_instruments = frozenset(config.candle_instruments)
        self.feed = FeedClient(
            config.feed_url,
            instruments=self._candle_instruments | self.bus.instruments,
            on_message=self.handle_message,
        )

    def handle_message(self, raw: str | bytes) -> None:
        self.stats.received += 1
        try:
            tick = parse_tick(raw)
        except InvalidTickError as exc:
            self.stats.invalid += 1
            logger.debug("rejected message: %s", exc)
            return
        if self._dedup.is_duplicate(tick):
            self.stats.duplicates += 1
            return
        self.bus.publish(tick)
        if tick.instrument in self._candle_instruments:
            completed = self.aggregator.add(tick)
            if completed:
                self._candle_queue.put_nowait(completed)

    async def run(self, stop: asyncio.Event) -> None:
        await self.writer.open()
        logger.info("writing candles to %s", self._config.output_path)
        writer_task = asyncio.create_task(self._write_candles(), name="candle-writer")
        feed_task = asyncio.create_task(self.feed.run(), name="feed")
        strategy_tasks = [
            asyncio.create_task(run_strategy(s, sub), name=f"strategy-{s.name}")
            for s, sub in self._subscriptions
        ]
        stats_task = asyncio.create_task(self._log_stats_periodically(), name="stats")
        try:
            await stop.wait()
        finally:
            await _cancel(feed_task, stats_task)
            remaining = self.aggregator.flush()
            if remaining:
                logger.info("shutdown: writing %d open (possibly partial) candle(s)",
                            len(remaining))
                self._candle_queue.put_nowait(remaining)
            self._candle_queue.put_nowait(None)  # tells the writer to finish
            await writer_task
            await self.writer.close()
            await _cancel(*strategy_tasks)
            self._log_stats(final=True)

    async def _write_candles(self) -> None:
        while (batch := await self._candle_queue.get()) is not None:
            await self.writer.write(batch)
            self.stats.candles_completed += len(batch)
            for c in batch:
                logger.info(
                    "CANDLE %-9s %s  O %-9s H %-9s L %-9s C %-9s V %-7d trades %d",
                    c.instrument, c.start.strftime("%H:%M"), c.open, c.high, c.low,
                    c.close, c.volume, c.trades,
                )

    async def _log_stats_periodically(self) -> None:
        while True:
            await asyncio.sleep(self._config.stats_interval_s)
            self._log_stats()

    def _log_stats(self, final: bool = False) -> None:
        s = self.stats
        per_strategy = ", ".join(
            f"{st.name}: {st.ticks_seen} seen/{sub.dropped} dropped"
            for st, sub in self._subscriptions
        )
        logger.info(
            "%s received=%d invalid=%d duplicates=%d late=%d candles=%d connections=%d | %s",
            "FINAL" if final else "stats",
            s.received, s.invalid, s.duplicates, self.aggregator.late_ticks,
            s.candles_completed, self.feed.connections, per_strategy,
        )


async def _cancel(*tasks: asyncio.Task) -> None:
    for task in tasks:
        task.cancel()
    for task in tasks:
        with contextlib.suppress(asyncio.CancelledError):
            await task
