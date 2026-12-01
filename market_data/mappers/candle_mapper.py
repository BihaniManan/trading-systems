"""MAPPER — domain Candle -> CSV row.

Used by: repositories/candle_repository.py
"""

from market_data.domain.models import Candle

CSV_HEADER = ["instrument", "interval_start", "open", "high", "low", "close", "volume", "trades"]


def to_csv_row(candle: Candle) -> list[str]:
    return [
        candle.instrument,
        candle.start.strftime("%Y-%m-%dT%H:%M:%SZ"),  # UTC, ISO-8601
        str(candle.open),
        str(candle.high),
        str(candle.low),
        str(candle.close),
        str(candle.volume),
        str(candle.trades),
    ]
