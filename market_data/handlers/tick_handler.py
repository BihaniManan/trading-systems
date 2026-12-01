"""[2] HANDLER — validates each raw message and turns it into a Tick.

Called by: transport/feed_client.py    (once per raw message)
Calls:     mappers/tick_mapper.py       (dict -> Tick)
           services/market_data_service.py

Like an HTTP handler: it owns input validation, so the service only ever sees
valid domain objects. Invalid messages are counted and dropped; the connection
stays up.

Prices are decoded straight from the JSON text into Decimal
(`parse_float=Decimal`), so 25999.50 stays exactly 25999.50, never a float.
"""

import json
import logging
import re
from datetime import datetime
from decimal import Decimal

from market_data.domain.errors import InvalidTickError
from market_data.mappers import tick_mapper
from market_data.services.market_data_service import MarketDataService

logger = logging.getLogger(__name__)

_INSTRUMENT = re.compile(r"^[A-Z0-9][A-Z0-9&._-]{0,31}$")


class TickHandler:
    def __init__(self, service: MarketDataService) -> None:
        self._service = service
        self.received = 0
        self.invalid = 0

    def handle(self, raw: str | bytes) -> None:
        self.received += 1
        try:
            message = decode(raw)
            validate(message)
        except InvalidTickError as exc:
            self.invalid += 1
            logger.debug("rejected message: %s", exc)
            return
        self._service.process(tick_mapper.to_tick(message))


def decode(raw: str | bytes) -> dict:
    try:
        message = json.loads(raw, parse_float=Decimal)
    except (ValueError, UnicodeDecodeError) as exc:
        raise InvalidTickError("not valid JSON") from exc
    if not isinstance(message, dict):
        raise InvalidTickError("not a JSON object")
    return message


def validate(message: dict) -> None:
    """Raises InvalidTickError describing the first problem found."""
    instrument = message.get("instrument")
    if not isinstance(instrument, str) or not _INSTRUMENT.match(instrument):
        raise InvalidTickError(f"invalid instrument: {instrument!r}")

    timestamp = message.get("timestamp")
    try:
        parsed = datetime.fromisoformat(timestamp)  # accepts a trailing "Z" on 3.11+
    except (TypeError, ValueError):
        raise InvalidTickError(f"invalid timestamp: {timestamp!r}") from None
    if parsed.tzinfo is None:
        raise InvalidTickError(f"timestamp has no timezone: {timestamp!r}")

    ltp = message.get("ltp")
    if not _is_number(ltp) or not Decimal(ltp).is_finite() or ltp <= 0:
        raise InvalidTickError(f"ltp must be a positive number: {ltp!r}")

    ltq = message.get("ltq")
    if not _is_number(ltq) or not Decimal(ltq).is_finite() or ltq <= 0 or ltq != int(ltq):
        raise InvalidTickError(f"ltq must be a positive whole number: {ltq!r}")


def _is_number(value: object) -> bool:
    # bool is a subclass of int in Python: `true` must not pass as the number 1.
    return isinstance(value, (int, Decimal)) and not isinstance(value, bool)
