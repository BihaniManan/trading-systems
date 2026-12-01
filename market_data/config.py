"""All settings of the consumer side in one place. The CLI fills this in."""

from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path


@dataclass(frozen=True)
class MarketDataConfig:
    feed_url: str = "ws://127.0.0.1:8765"
    candle_instruments: tuple[str, ...] = ("INFY", "TCS", "RELIANCE", "HDFCBANK")
    output_path: Path = Path("output/candles.csv")
    # How late (in exchange time) an out-of-order tick may arrive and still count.
    allowed_lateness: timedelta = timedelta(seconds=2)
    # Per-strategy queue size before the oldest ticks are dropped.
    strategy_queue_capacity: int = 1_000
    stats_interval_s: float = 10.0
