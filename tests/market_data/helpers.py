from datetime import UTC, datetime, timedelta
from decimal import Decimal

from market_data.domain.models import Tick

T0 = datetime(2026, 11, 17, 9, 15, tzinfo=UTC)


def tick(
    seconds: float, ltp: str = "100", ltq: int = 1, instrument: str = "INFY"
) -> Tick:
    return Tick(
        instrument=instrument,
        timestamp=T0 + timedelta(seconds=seconds),
        ltp=Decimal(ltp),
        ltq=ltq,
    )
