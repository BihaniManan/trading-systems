"""MAPPER — wire message (dict) -> domain Tick.

Used by: handlers/tick_handler.py, only AFTER the message has been validated.
"""

from datetime import UTC, datetime
from decimal import Decimal

from market_data.domain.models import Tick


def to_tick(message: dict) -> Tick:
    return Tick(
        instrument=message["instrument"],
        timestamp=datetime.fromisoformat(message["timestamp"]).astimezone(UTC),
        ltp=Decimal(message["ltp"]),
        ltq=int(message["ltq"]),
    )
