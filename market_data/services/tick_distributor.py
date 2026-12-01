"""[3] SERVICE — fans ticks out from ONE upstream connection to many strategies.

Called by: services/market_data_service.py (publish), app.py (subscribe)
Read by:  strategies/base.py (each strategy reads its own Subscription)

* Routing: an index instrument -> subscriptions, so publishing a tick touches only
  the strategies that asked for that instrument (O(interested subscribers)).
* Zero-copy: every subscriber receives the same immutable Tick object.
* Never blocks ingestion: each strategy has its own bounded queue, and
  `publish` only uses put_nowait. A slow or stuck strategy can't delay the feed
  or the other strategies.
* Backpressure policy: when a strategy's queue is full, its OLDEST tick is
  dropped (and counted) to make room. The strategy falls behind on history but
  always catches up to the current market, and memory stays bounded.
  Blocking instead would let one slow strategy stall everyone.
"""

import asyncio
from collections.abc import Iterable

from market_data.domain.models import Tick


class Subscription:
    def __init__(self, name: str, instruments: frozenset[str], capacity: int) -> None:
        self.name = name
        self.instruments = instruments
        self._queue: asyncio.Queue[Tick] = asyncio.Queue(maxsize=capacity)
        self.delivered = 0
        self.dropped = 0

    def offer(self, tick: Tick) -> None:
        if self._queue.full():
            self._queue.get_nowait()
            self.dropped += 1
        self._queue.put_nowait(tick)
        self.delivered += 1

    async def get(self) -> Tick:
        return await self._queue.get()

    @property
    def backlog(self) -> int:
        return self._queue.qsize()


class TickDistributor:
    def __init__(self) -> None:
        self._by_instrument: dict[str, tuple[Subscription, ...]] = {}

    def subscribe(
        self, name: str, instruments: Iterable[str], capacity: int = 1_000
    ) -> Subscription:
        subscription = Subscription(name, frozenset(instruments), capacity)
        for instrument in subscription.instruments:
            # Copy-on-write tuples: publish() always iterates a stable snapshot.
            current = self._by_instrument.get(instrument, ())
            self._by_instrument[instrument] = (*current, subscription)
        return subscription

    def unsubscribe(self, subscription: Subscription) -> None:
        for instrument in subscription.instruments:
            remaining = tuple(
                s for s in self._by_instrument.get(instrument, ()) if s is not subscription
            )
            if remaining:
                self._by_instrument[instrument] = remaining
            else:
                self._by_instrument.pop(instrument, None)

    @property
    def instruments(self) -> frozenset[str]:
        return frozenset(self._by_instrument)

    def publish(self, tick: Tick) -> None:
        for subscription in self._by_instrument.get(tick.instrument, ()):
            subscription.offer(tick)
