"""DOMAIN — the requests a producer can make (the contract between the layers).

Built by:     api/order_executor.py
Validated by: handlers/order_handler.py
Mapped by:    mappers/action_mapper.py  (request -> OrderAction)
"""

from dataclasses import dataclass
from decimal import Decimal

from order_executor.domain.models import Side


@dataclass(frozen=True, slots=True)
class PlaceRequest:
    order_id: str  # chosen by the caller (a client order id), so it can modify/cancel at once
    symbol: str
    side: Side
    quantity: int
    price: Decimal | None = None  # None = market order


@dataclass(frozen=True, slots=True)
class ModifyRequest:
    order_id: str
    quantity: int | None = None
    price: Decimal | None = None


@dataclass(frozen=True, slots=True)
class CancelRequest:
    order_id: str
