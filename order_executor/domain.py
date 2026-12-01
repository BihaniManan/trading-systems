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


class ActionOutcome(StrEnum):
    SENT = "SENT"  # dispatched to the exchange and acknowledged
    WITHDRAWN = "WITHDRAWN"  # never sent: the order was cancelled while this was still queued
    CANCELLED_LOCALLY = "CANCELLED_LOCALLY"  # cancel needed no exchange call: nothing was sent yet


@dataclass(frozen=True, slots=True)
class OrderAction:
    """One exchange-bound request. Placements, modifications and cancellations
    are all actions and all draw from the same rate limit."""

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


class OrderExecutorError(Exception):
    pass


class UnknownOrderError(OrderExecutorError):
    pass


class DuplicateOrderError(OrderExecutorError):
    pass


class OrderClosedError(OrderExecutorError):
    """The order is cancelled (or a cancel is already queued); it can't be changed."""


class ExecutorClosedError(OrderExecutorError):
    pass
