"""Tracks each order's lifecycle on our side.

Two jobs:
1. Reject impossible actions locally (modify an unknown order, cancel twice...)
   BEFORE they are queued, so they never cost rate-limit budget.
2. Let a cancel withdraw an order that has not been sent yet. If the PLACE is
   still waiting in the queue, the order never needs to reach the exchange: the
   PLACE, any queued MODIFYs and the CANCEL are all dropped, saving 2+ actions of
   the 10/s budget exactly when the queue is busiest.

States
    PENDING_NEW     PLACE queued, not yet taken by the dispatcher
    LIVE            PLACE taken by the dispatcher (sent or about to be)
    CANCEL_PENDING  CANCEL queued
    CANCELLED       CANCEL sent, or withdrawn before anything was sent

Only the event loop thread touches this object and no method awaits, so every
method runs atomically with respect to other coroutines: no locks needed.
"""

from dataclasses import dataclass, field
from enum import StrEnum

from order_executor.domain import (
    ActionType,
    DuplicateOrderError,
    OrderClosedError,
    UnknownOrderError,
)


class OrderState(StrEnum):
    PENDING_NEW = "PENDING_NEW"
    LIVE = "LIVE"
    CANCEL_PENDING = "CANCEL_PENDING"
    CANCELLED = "CANCELLED"


@dataclass(eq=False)
class _Order:
    state: OrderState
    queued: list = field(default_factory=list)  # this order's actions still in the queue


class OrderBook:
    def __init__(self) -> None:
        self._orders: dict[str, _Order] = {}

    def state(self, order_id: str) -> OrderState:
        return self._get(order_id).state

    def add_place(self, order_id: str, pending: object) -> None:
        if order_id in self._orders:
            raise DuplicateOrderError(f"order id {order_id!r} already used")
        self._orders[order_id] = _Order(OrderState.PENDING_NEW, [pending])

    def add_modify(self, order_id: str, pending: object) -> None:
        order = self._get(order_id)
        if order.state not in (OrderState.PENDING_NEW, OrderState.LIVE):
            raise OrderClosedError(f"order {order_id!r} is {order.state}")
        order.queued.append(pending)

    def add_cancel(self, order_id: str, pending: object) -> list:
        """Returns the queued actions to withdraw if the order was never sent,
        or an empty list if a real CANCEL must go to the exchange."""
        order = self._get(order_id)
        if order.state is OrderState.PENDING_NEW:
            withdrawn, order.queued = order.queued, []
            order.state = OrderState.CANCELLED
            return withdrawn
        if order.state is not OrderState.LIVE:
            raise OrderClosedError(f"order {order_id!r} is {order.state}")
        order.state = OrderState.CANCEL_PENDING
        order.queued.append(pending)
        return []

    def on_dispatch(self, order_id: str, action_type: ActionType, pending: object) -> None:
        """The dispatcher has taken this action from the queue: it is now committed."""
        order = self._orders[order_id]
        order.queued.remove(pending)
        if action_type is ActionType.PLACE:
            order.state = OrderState.LIVE
        elif action_type is ActionType.CANCEL:
            order.state = OrderState.CANCELLED

    def _get(self, order_id: str) -> _Order:
        try:
            return self._orders[order_id]
        except KeyError:
            raise UnknownOrderError(f"unknown order {order_id!r}") from None
