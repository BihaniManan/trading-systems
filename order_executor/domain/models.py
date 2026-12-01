"""DOMAIN — the core data of the module. Used by every layer; depends on nothing."""

from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum


class ActionType(StrEnum):
    PLACE = "PLACE"
    MODIFY = "MODIFY"
    CANCEL = "CANCEL"


class Side(StrEnum):
    BUY = "BUY"
    SELL = "SELL"


class OrderState(StrEnum):
    """Our local view of an order.

    PENDING_NEW ──PLACE sent──▶ LIVE ──cancel──▶ CANCEL_PENDING ──CANCEL sent──▶ CANCELLED
         └──── cancel while the PLACE is still queued (nothing was sent) ─────────▲
    """

    PENDING_NEW = "PENDING_NEW"
    LIVE = "LIVE"
    CANCEL_PENDING = "CANCEL_PENDING"
    CANCELLED = "CANCELLED"

    @property
    def accepts_modify(self) -> bool:
        return self in (OrderState.PENDING_NEW, OrderState.LIVE)


class ActionOutcome(StrEnum):
    SENT = "SENT"  # dispatched to the exchange and acknowledged
    WITHDRAWN = "WITHDRAWN"  # never sent: the order was cancelled while this was still queued
    CANCELLED_LOCALLY = "CANCELLED_LOCALLY"  # cancel needed no exchange call: nothing was sent


@dataclass(frozen=True, slots=True)
class OrderAction:
    """One exchange-bound request. Placements, modifications and cancellations
    are all actions, and they all draw from the same rate limit."""

    action_id: int
    action_type: ActionType
    order_id: str
    symbol: str | None = None
    side: Side | None = None
    quantity: int | None = None
    price: Decimal | None = None


@dataclass(frozen=True, slots=True)
class ActionResult:
    action: OrderAction
    outcome: ActionOutcome
    queued_for_s: float  # time spent waiting in the queue (mostly waiting for a permit)
