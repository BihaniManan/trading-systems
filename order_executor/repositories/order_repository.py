"""[4] REPOSITORY — current state of every order (in memory).

Called by: handlers/order_handler.py        (check / change state on requests)
           services/dispatch_service.py     (state change when an action is sent)

Keeping state in one place lets the handler reject impossible actions (modify
an unknown order, cancel twice) BEFORE they cost any rate-limit budget.
To survive restarts, back this with SQLite; the interface stays the same.

Only the event-loop thread uses it and no method awaits, so each call is
atomic with respect to other coroutines: no locks needed.
"""

from order_executor.domain.errors import DuplicateOrderError, UnknownOrderError
from order_executor.domain.models import ActionType, OrderAction, OrderState


class OrderRepository:
    def __init__(self) -> None:
        self._states: dict[str, OrderState] = {}

    def add(self, order_id: str) -> None:
        if order_id in self._states:
            raise DuplicateOrderError(f"order id {order_id!r} already used")
        self._states[order_id] = OrderState.PENDING_NEW

    def get_state(self, order_id: str) -> OrderState:
        try:
            return self._states[order_id]
        except KeyError:
            raise UnknownOrderError(f"unknown order {order_id!r}") from None

    def set_state(self, order_id: str, state: OrderState) -> None:
        self._states[order_id] = state

    def record_dispatch(self, action: OrderAction) -> None:
        """Once a PLACE is sent the order is live; once a CANCEL is sent it is cancelled."""
        if action.action_type is ActionType.PLACE:
            self._states[action.order_id] = OrderState.LIVE
        elif action.action_type is ActionType.CANCEL:
            self._states[action.order_id] = OrderState.CANCELLED
