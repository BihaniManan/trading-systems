"""[3] SERVICE — aggregates ticks into one-minute OHLC candles using EXCHANGE time.

Called by: services/market_data_service.py

Interval boundaries
    Intervals are half-open, [09:15:00, 09:16:00). A tick at exactly 09:16:00.000
    opens the next candle.

When is a candle complete? (event-time watermark)
    Ticks can arrive slightly out of order, so a candle cannot be closed the
    moment the first 09:16 tick arrives: a 09:15:59.900 tick may still be in
    flight. We track a watermark:

        watermark = newest exchange timestamp seen (any instrument) - allowed_lateness

    Every candle whose interval ends at or before the watermark is final. It is
    emitted once and never changes again. The watermark is shared across
    instruments (one exchange, one clock), so a quiet instrument's candle is
    still closed on time because other instruments keep moving the clock.

Out-of-order ticks
    * within the lateness window: accepted. Open and close are chosen by
      TIMESTAMP, not arrival order (open = earliest trade, close = latest trade).
    * older than a candle that is already final: dropped and counted as late,
      because that candle has already been written.

The class is pure and synchronous: no I/O, no awaits, O(1) per tick. That keeps
it trivially testable and lets it run inline in the ingestion path.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

from market_data.domain.models import Candle, Tick, interval_start


@dataclass(slots=True)
class _CandleBuilder:
    instrument: str
    start: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    trades: int
    first_ts: datetime
    last_ts: datetime

    @classmethod
    def from_tick(cls, tick: Tick, start: datetime) -> "_CandleBuilder":
        return cls(
            instrument=tick.instrument,
            start=start,
            open=tick.ltp,
            high=tick.ltp,
            low=tick.ltp,
            close=tick.ltp,
            volume=tick.ltq,
            trades=1,
            first_ts=tick.timestamp,
            last_ts=tick.timestamp,
        )

    def add(self, tick: Tick) -> None:
        self.high = max(self.high, tick.ltp)
        self.low = min(self.low, tick.ltp)
        self.volume += tick.ltq
        self.trades += 1
        if tick.timestamp < self.first_ts:  # an earlier trade arrived late: it is the open
            self.first_ts, self.open = tick.timestamp, tick.ltp
        if tick.timestamp >= self.last_ts:  # same timestamp: the later arrival is the close
            self.last_ts, self.close = tick.timestamp, tick.ltp

    def build(self) -> Candle:
        return Candle(
            instrument=self.instrument,
            start=self.start,
            open=self.open,
            high=self.high,
            low=self.low,
            close=self.close,
            volume=self.volume,
            trades=self.trades,
        )


class CandleAggregator:
    def __init__(self, allowed_lateness: timedelta) -> None:
        self._lateness = allowed_lateness
        self._open: dict[tuple[str, datetime], _CandleBuilder] = {}
        self._newest: datetime | None = None
        self._final_before: datetime | None = None  # every interval starting before this is final
        self.late_ticks = 0

    def add(self, tick: Tick) -> list[Candle]:
        """Adds one tick and returns any candles that became final because of it."""
        start = interval_start(tick.timestamp)
        if self._final_before is not None and start < self._final_before:
            self.late_ticks += 1
            return []

        key = (tick.instrument, start)
        builder = self._open.get(key)
        if builder is None:
            self._open[key] = _CandleBuilder.from_tick(tick, start)
        else:
            builder.add(tick)

        if self._newest is None or tick.timestamp > self._newest:
            self._newest = tick.timestamp
            return self._close_completed()
        return []

    def flush(self) -> list[Candle]:
        """Shutdown: emit every open candle, including the current (partial) minute."""
        candles = [self._open[key].build() for key in sorted(self._open, key=_by_time)]
        self._open.clear()
        return candles

    @property
    def open_candles(self) -> int:
        return len(self._open)

    def _close_completed(self) -> list[Candle]:
        watermark = self._newest - self._lateness
        final_before = interval_start(watermark)
        if self._final_before is not None and final_before <= self._final_before:
            return []
        self._final_before = final_before
        ready = sorted((key for key in self._open if key[1] < final_before), key=_by_time)
        return [self._open.pop(key).build() for key in ready]


def _by_time(key: tuple[str, datetime]) -> tuple[datetime, str]:
    instrument, start = key
    return (start, instrument)
