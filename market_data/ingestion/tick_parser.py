"""Handler layer: turns a raw WebSocket message into a validated Tick, or rejects it.

Prices are parsed straight from the JSON text into Decimal (`parse_float=Decimal`),
so 25999.50 stays exactly 25999.50 instead of becoming a binary float.
"""

import json
import re
from datetime import UTC, datetime
from decimal import Decimal

from market_data.domain import Tick

_INSTRUMENT = re.compile(r"^[A-Z0-9][A-Z0-9&._-]{0,31}$")


class InvalidTickError(ValueError):
    pass


def parse_tick(raw: str | bytes) -> Tick:
    try:
        data = json.loads(raw, parse_float=Decimal)
    except (ValueError, UnicodeDecodeError) as exc:
        raise InvalidTickError("message is not valid JSON") from exc
    if not isinstance(data, dict):
        raise InvalidTickError("message is not a JSON object")
    return tick_from_dict(data)


def tick_from_dict(data: dict) -> Tick:
    """Mapper from the wire format to the domain Tick, validating every field."""
    instrument = data.get("instrument")
    if not isinstance(instrument, str) or not _INSTRUMENT.match(instrument):
        raise InvalidTickError(f"invalid instrument: {instrument!r}")

    return Tick(
        instrument=instrument,
        timestamp=_parse_timestamp(data.get("timestamp")),
        ltp=_parse_price(data.get("ltp")),
        ltq=_parse_quantity(data.get("ltq")),
    )


def _parse_timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise InvalidTickError(f"invalid timestamp: {value!r}")
    try:
        parsed = datetime.fromisoformat(value)  # accepts a trailing "Z" on Python 3.11+
    except ValueError as exc:
        raise InvalidTickError(f"invalid timestamp: {value!r}") from exc
    if parsed.tzinfo is None:
        raise InvalidTickError(f"timestamp has no timezone: {value!r}")
    return parsed.astimezone(UTC)


def _parse_price(value: object) -> Decimal:
    # bool is a subclass of int in Python; `true` must not become a price of 1.
    if isinstance(value, bool) or not isinstance(value, (int, Decimal)):
        raise InvalidTickError(f"invalid ltp: {value!r}")
    price = Decimal(value)
    if not price.is_finite() or price <= 0:
        raise InvalidTickError(f"ltp must be positive: {value!r}")
    return price


def _parse_quantity(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, Decimal)):
        raise InvalidTickError(f"invalid ltq: {value!r}")
    if isinstance(value, Decimal):
        if not value.is_finite() or value != value.to_integral_value():
            raise InvalidTickError(f"ltq must be a whole number: {value!r}")
        value = int(value)
    if value <= 0:
        raise InvalidTickError(f"ltq must be positive: {value!r}")
    return value
