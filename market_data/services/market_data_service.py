"""[3] SERVICE — the business flow for one valid tick.

Called by: handlers/tick_handler.py
Calls:     services/duplicate_filter.py     drop exact replays
           services/tick_distributor.py     fan out to strategies
           services/candle_aggregator.py    update one-minute candles
           repositories/candle_repository.py   save candles that just completed

Reads top to bottom as the flow itself. Everything here is synchronous and
O(1) per tick, with no I/O and no awaits, so the transport layer can call it for
every message without ever falling behind. (Saving a candle only queues it;
the repository writes to disk in the background.)
"""

import logging

from market_data.domain.models import Candle, Tick
from market_data.repositories.candle_repository import CandleRepository
from market_data.services.candle_aggregator import CandleAggregator
from market_data.services.duplicate_filter import DuplicateFilter
from market_data.services.tick_distributor import TickDistributor

logger = logging.getLogger(__name__)


class MarketDataService:
    def __init__(
        self,
        duplicates: DuplicateFilter,
        distributor: TickDistributor,
        aggregator: CandleAggregator,
        candles: CandleRepository,
        candle_instruments: frozenset[str],
    ) -> None:
        self._duplicates = duplicates
        self._distributor = distributor
        self._aggregator = aggregator
        self._candles = candles
        self._candle_instruments = candle_instruments
        self.duplicate_ticks = 0
        self.candles_completed = 0

    def process(self, tick: Tick) -> None:
        if self._duplicates.is_duplicate(tick):
            self.duplicate_ticks += 1
            return

        self._distributor.publish(tick)

        if tick.instrument in self._candle_instruments:
            completed = self._aggregator.add(tick)
            if completed:
                self._save(completed)

    def flush(self) -> None:
        """Shutdown: save every candle that is still open (the last one may be partial)."""
        remaining = self._aggregator.flush()
        if remaining:
            logger.info("shutdown: saving %d open (possibly partial) candle(s)", len(remaining))
            self._save(remaining)

    @property
    def late_ticks(self) -> int:
        return self._aggregator.late_ticks

    def _save(self, candles: list[Candle]) -> None:
        self._candles.save(candles)
        self.candles_completed += len(candles)
        for c in candles:
            logger.info(
                "CANDLE %-9s %s  O %-9s H %-9s L %-9s C %-9s V %-7d trades %d",
                c.instrument, c.start.strftime("%H:%M"), c.open, c.high, c.low, c.close,
                c.volume, c.trades,
            )
