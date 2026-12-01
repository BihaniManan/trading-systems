"""SUBSCRIBERS — strategies consume ticks from the distributor; they are not a layer.

Started by: app.py (one task per strategy)
Reads from: services/tick_distributor.py (the strategy's own Subscription)
"""

import logging
from abc import ABC, abstractmethod

from market_data.domain.models import Tick
from market_data.services.tick_distributor import Subscription

logger = logging.getLogger(__name__)


class Strategy(ABC):
    """A consumer of ticks. Each strategy runs in its own task with its own queue."""

    def __init__(self, name: str, instruments: list[str]) -> None:
        self.name = name
        self.instruments = frozenset(instruments)
        self.ticks_seen = 0

    @abstractmethod
    async def on_tick(self, tick: Tick) -> None: ...


async def run_strategy(strategy: Strategy, subscription: Subscription) -> None:
    """Feeds a strategy from its subscription until cancelled.

    An exception in one tick is logged and the strategy keeps running: a bug in
    one strategy must not take down the feed or the other strategies.
    """
    while True:
        tick = await subscription.get()
        strategy.ticks_seen += 1
        try:
            await strategy.on_tick(tick)
        except Exception:
            logger.exception("strategy %s failed on %s", strategy.name, tick)
