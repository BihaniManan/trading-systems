"""COMPOSITION ROOT — the only place that knows how the layers connect.

    [1] transport/feed_client.py      raw message
         │
    [2] handlers/tick_handler.py      validate -> Tick
         │
    [3] services/market_data_service.py
         ├─ duplicate_filter          drop replays
         ├─ tick_distributor  ──────▶ strategies/ (one task + one queue each)
         └─ candle_aggregator         completed candles
         │
    [4] repositories/candle_repository.py   CSV

Each layer only knows the one below it. This file builds them bottom-up, starts
the background tasks, and shuts everything down in an order that loses nothing:
    1. stop the transport      (no new ticks)
    2. flush open candles      (service -> repository)
    3. close the repository    (drain queue, flush, fsync)
    4. stop the strategies
"""

import asyncio
import contextlib
import logging

from market_data.config import MarketDataConfig
from market_data.domain.models import CANDLE_INTERVAL
from market_data.handlers.tick_handler import TickHandler
from market_data.repositories.candle_repository import CsvCandleRepository
from market_data.services.candle_aggregator import CandleAggregator
from market_data.services.duplicate_filter import DuplicateFilter
from market_data.services.market_data_service import MarketDataService
from market_data.services.tick_distributor import Subscription, TickDistributor
from market_data.strategies.base import Strategy, run_strategy
from market_data.transport.feed_client import FeedClient

logger = logging.getLogger(__name__)


class MarketDataApp:
    def __init__(self, config: MarketDataConfig, strategies: list[Strategy]) -> None:
        self._config = config

        # [4] repository
        self.repository = CsvCandleRepository(config.output_path)

        # [3] services
        self.distributor = TickDistributor()
        self.subscriptions: list[tuple[Strategy, Subscription]] = [
            (s, self.distributor.subscribe(s.name, s.instruments, config.strategy_queue_capacity))
            for s in strategies
        ]
        self.service = MarketDataService(
            duplicates=DuplicateFilter(retention=CANDLE_INTERVAL + config.allowed_lateness),
            distributor=self.distributor,
            aggregator=CandleAggregator(allowed_lateness=config.allowed_lateness),
            candles=self.repository,
            candle_instruments=frozenset(config.candle_instruments),
        )

        # [2] handler
        self.handler = TickHandler(self.service)

        # [1] transport: one connection, subscribed to everything anyone needs
        self.feed = FeedClient(
            config.feed_url,
            instruments=set(config.candle_instruments) | self.distributor.instruments,
            on_message=self.handler.handle,
        )

    async def run(self, stop: asyncio.Event) -> None:
        await self.repository.start()
        logger.info("writing candles to %s", self._config.output_path)
        strategy_tasks = [
            asyncio.create_task(run_strategy(s, sub), name=f"strategy-{s.name}")
            for s, sub in self.subscriptions
        ]
        feed_task = asyncio.create_task(self.feed.run(), name="feed")
        stats_task = asyncio.create_task(self._log_stats_every_interval(), name="stats")
        try:
            await stop.wait()
        finally:
            await _cancel(feed_task, stats_task)  # 1. no new ticks
            self.service.flush()  # 2. open candles -> repository
            await self.repository.close()  # 3. everything on disk
            await _cancel(*strategy_tasks)  # 4. strategies
            self.log_stats(final=True)

    async def _log_stats_every_interval(self) -> None:
        while True:
            await asyncio.sleep(self._config.stats_interval_s)
            self.log_stats()

    def log_stats(self, final: bool = False) -> None:
        strategies = ", ".join(
            f"{s.name}: {s.ticks_seen} seen/{sub.dropped} dropped" for s, sub in self.subscriptions
        )
        logger.info(
            "%s received=%d invalid=%d duplicates=%d late=%d candles=%d connections=%d | %s",
            "FINAL" if final else "stats",
            self.handler.received, self.handler.invalid, self.service.duplicate_ticks,
            self.service.late_ticks, self.service.candles_completed, self.feed.connections,
            strategies,
        )


async def _cancel(*tasks: asyncio.Task) -> None:
    for task in tasks:
        task.cancel()
    for task in tasks:
        with contextlib.suppress(asyncio.CancelledError):
            await task
