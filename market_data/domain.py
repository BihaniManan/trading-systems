"""Domain objects shared by every layer of the market data module."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

CANDLE_INTERVAL = timedelta(minutes=1)


@dataclass(frozen=True, slots=True)
class Tick:
    """One executed trade.

    Frozen (immutable), so a single instance can be handed to every strategy
    without copying and without one strategy being able to change what another sees.
    """

    instrument: str
    timestamp: datetime  # exchange time, timezone-aware UTC
    ltp: Decimal  # last traded price
    ltq: int  # last traded quantity

    @property
    def identity(self) -> tuple[str, datetime, Decimal, int]:
        """The feed carries no trade id, so an exact repeat of all fields counts as a duplicate."""
        return (self.instrument, self.timestamp, self.ltp, self.ltq)


@dataclass(frozen=True, slots=True)
class Candle:
    instrument: str
    start: datetime  # inclusive; the interval is [start, start + 1 minute)
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    trades: int


def interval_start(timestamp: datetime) -> datetime:
    """09:15:59.999 -> 09:15:00, and 09:16:00.000 -> 09:16:00 (intervals are half-open)."""
    return timestamp.replace(second=0, microsecond=0)
