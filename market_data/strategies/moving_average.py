"""SUBSCRIBER — sample strategy (see the class docstring)."""

import logging
from collections import deque
from decimal import Decimal

from market_data.domain.models import Tick
from market_data.strategies.base import Strategy

logger = logging.getLogger(__name__)


class MovingAverageCrossStrategy(Strategy):
    """Sample strategy: logs a signal when the price crosses its simple moving average.

    It only demonstrates consuming the feed; it does not trade. The SMA is kept
    in O(1) per tick with a running sum over a fixed-size window.
    """

    def __init__(self, name: str, instruments: list[str], window: int = 20) -> None:
        super().__init__(name, instruments)
        self._window = window
        self._prices: dict[str, deque[Decimal]] = {}
        self._sums: dict[str, Decimal] = {}
        self._above: dict[str, bool] = {}
        self.signals = 0

    async def on_tick(self, tick: Tick) -> None:
        prices = self._prices.setdefault(tick.instrument, deque())
        total = self._sums.get(tick.instrument, Decimal(0)) + tick.ltp
        prices.append(tick.ltp)
        if len(prices) > self._window:
            total -= prices.popleft()
        self._sums[tick.instrument] = total
        if len(prices) < self._window:
            return

        sma = total / self._window
        above = tick.ltp > sma
        previous = self._above.get(tick.instrument)
        self._above[tick.instrument] = above
        if previous is not None and above != previous:
            self.signals += 1
            logger.debug(
                "[%s] %s %s: ltp %s crossed %s SMA(%d) %.2f",
                self.name,
                tick.instrument,
                "BUY " if above else "SELL",
                tick.ltp,
                "above" if above else "below",
                self._window,
                sma,
            )
