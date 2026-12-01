"""LOCAL PUBLISHER — produces realistic-looking ticks (random walk on NSE price steps)."""

import random
import time
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_EVEN, Decimal

DEFAULT_PRICES = {
    "INFY": Decimal("1525.40"),
    "TCS": Decimal("3480.15"),
    "RELIANCE": Decimal("2925.60"),
    "HDFCBANK": Decimal("1710.05"),
}
_TICK_SIZE = Decimal("0.05")  # NSE price step


class ExchangeClock:
    """Exchange time that can run faster than wall time.

    With speed=30 one exchange minute passes in two wall-clock seconds, so a demo
    produces candles quickly. Candles depend only on these exchange timestamps,
    never on the consumer's clock, which is exactly what the brief requires.
    """

    def __init__(self, speed: float = 1.0, start: datetime | None = None) -> None:
        self._speed = speed
        self._start = start or datetime.now(UTC)
        self._started_at = time.monotonic()

    def now(self) -> datetime:
        elapsed = (time.monotonic() - self._started_at) * self._speed
        return self._start + timedelta(seconds=elapsed)


class TickGenerator:
    def __init__(self, prices: dict[str, Decimal], seed: int | None = None) -> None:
        self._prices = dict(prices)
        self._instruments = list(prices)
        self._random = random.Random(seed)

    @property
    def instruments(self) -> list[str]:
        return list(self._instruments)

    def next_tick(self, timestamp: datetime) -> dict:
        instrument = self._random.choice(self._instruments)
        move = Decimal(str(self._random.gauss(0, 0.0004)))  # ~4 bps per trade
        price = self._prices[instrument] * (1 + move)
        price = (price / _TICK_SIZE).quantize(Decimal(1), ROUND_HALF_EVEN) * _TICK_SIZE
        self._prices[instrument] = price
        return {
            "instrument": instrument,
            "timestamp": format_timestamp(timestamp),
            "ltp": float(price),
            "ltq": self._random.randint(1, 500),
        }


def format_timestamp(moment: datetime) -> str:
    """2026-11-17T09:15:00.125Z, millisecond precision, as in the brief."""
    utc = moment.astimezone(UTC)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"
