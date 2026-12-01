"""[3] SERVICE — drops exact replays of a tick.

Called by: services/market_data_service.py

Duplicate policy: the feed has no trade id, so a tick is a duplicate when ALL of
(instrument, timestamp, ltp, ltq) match a tick already seen. Two genuine trades
with identical values in the same millisecond would be merged; that is the
accepted cost of a feed without trade ids.

Memory is bounded by exchange time, not by count: identities older than
`retention` behind the newest timestamp seen are forgotten. Retention must cover
the candle lateness window, so any tick that could still change a candle is
deduplicated.
"""

import heapq
from datetime import datetime, timedelta

from market_data.domain.models import Tick


class DuplicateFilter:
    def __init__(self, retention: timedelta) -> None:
        self._retention = retention
        self._seen: set[tuple] = set()
        self._expiry: list[tuple[datetime, tuple]] = []  # min-heap ordered by timestamp
        self._newest: datetime | None = None

    def is_duplicate(self, tick: Tick) -> bool:
        identity = tick.identity
        if identity in self._seen:
            return True
        self._seen.add(identity)
        heapq.heappush(self._expiry, (tick.timestamp, identity))
        if self._newest is None or tick.timestamp > self._newest:
            self._newest = tick.timestamp
            self._forget_old()
        return False

    def __len__(self) -> int:
        return len(self._seen)

    def _forget_old(self) -> None:
        cutoff = self._newest - self._retention
        while self._expiry and self._expiry[0][0] < cutoff:
            _, identity = heapq.heappop(self._expiry)
            self._seen.discard(identity)
