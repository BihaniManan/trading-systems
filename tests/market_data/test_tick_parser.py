from datetime import UTC, datetime
from decimal import Decimal

import pytest

from market_data.ingestion.tick_parser import InvalidTickError, parse_tick


def test_parses_the_example_tick_from_the_brief_exactly():
    raw = (
        '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00.125Z",'
        ' "ltp": 25999.50, "ltq": 25}'
    )

    tick = parse_tick(raw)

    assert tick.instrument == "INFY"
    assert tick.timestamp == datetime(2026, 11, 17, 9, 15, 0, 125000, tzinfo=UTC)
    assert tick.ltp == Decimal("25999.50")  # exact, not a binary float
    assert tick.ltq == 25


def test_non_utc_offsets_are_normalised_to_utc():
    tick = parse_tick(
        '{"instrument": "TCS", "timestamp": "2026-11-17T14:45:00+05:30", "ltp": 1, "ltq": 1}'
    )
    assert tick.timestamp == datetime(2026, 11, 17, 9, 15, tzinfo=UTC)


@pytest.mark.parametrize(
    "raw",
    [
        "not json",
        "[1, 2]",
        '{"timestamp": "2026-11-17T09:15:00Z", "ltp": 1, "ltq": 1}',  # no instrument
        '{"instrument": "infy lower", "timestamp": "2026-11-17T09:15:00Z", "ltp": 1, "ltq": 1}',
        '{"instrument": "INFY", "timestamp": "yesterday", "ltp": 1, "ltq": 1}',
        '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00", "ltp": 1, "ltq": 1}',  # naive
        '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00Z", "ltp": -5, "ltq": 1}',
        '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00Z", "ltp": "10", "ltq": 1}',
        '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00Z", "ltp": true, "ltq": 1}',
        '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00Z", "ltp": 1, "ltq": 2.5}',
        '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00Z", "ltp": 1, "ltq": 0}',
        '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00Z", "ltp": NaN, "ltq": 1}',
    ],
)
def test_invalid_messages_are_rejected(raw):
    with pytest.raises(InvalidTickError):
        parse_tick(raw)
