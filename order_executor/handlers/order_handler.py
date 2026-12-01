"""[2] HANDLER — validates each request, then hands it to the dispatch service.

Called by: api/order_executor.py
Calls:     repositories/order_repository.py   (is this action allowed for this order?)
           mappers/action_mapper.py            (request -> OrderAction)
           services/dispatch_service.py        (submit / withdraw)

Everything rejected here fails immediately with an error and never costs any
of the exchange's rate-limit budget:
    * bad fields (empty order id, quantity <= 0, price <= 0, ...)
    * reused order id, unknown order, or acting on a cancelled order

Cancel has one special case: if the order's PLACE is still waiting in our queue,
nothing has reached the exchange yet. The PLACE (and any queued MODIFY) are
withdrawn and the cancel completes locally, saving 2+ actions of budget exactly
when the queue is busiest.
"""

import asyncio
import itertools
import re
from decimal import Decimal

from order_executor.domain.errors import InvalidRequestError, OrderClosedError
from order_executor.domain.models import (
    ActionOutcome,
    ActionResult,
    OrderState,
    Side,
)
from order_executor.domain.requests import CancelRequest, ModifyRequest, PlaceRequest
from order_executor.mappers import action_mapper
from order_executor.repositories.order_repository import OrderRepository
from order_executor.services.dispatch_service import DispatchService

_ORDER_ID = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
_SYMBOL = re.compile(r"^[A-Z0-9][A-Z0-9&._-]{0,31}$")


class OrderHandler:
    def __init__(self, orders: OrderRepository, dispatcher: DispatchService) -> None:
        self._orders = orders
        self._dispatcher = dispatcher
        self._action_ids = itertools.count(1)

    async def place(self, request: PlaceRequest) -> asyncio.Future[ActionResult]:
        _check_order_id(request.order_id)
        if not _SYMBOL.match(request.symbol or ""):
            raise InvalidRequestError(f"invalid symbol {request.symbol!r}")
        if not isinstance(request.side, Side):
            raise InvalidRequestError(f"invalid side {request.side!r}")
        _check_quantity(request.quantity, required=True)
        _check_price(request.price)

        self._orders.add(request.order_id)  # raises if the id was used before
        return await self._dispatcher.submit(self._to_action(request))

    async def modify(self, request: ModifyRequest) -> asyncio.Future[ActionResult]:
        _check_order_id(request.order_id)
        if request.quantity is None and request.price is None:
            raise InvalidRequestError("modify needs a new quantity or price")
        _check_quantity(request.quantity, required=False)
        _check_price(request.price)

        state = self._orders.get_state(request.order_id)  # raises if unknown
        if not state.accepts_modify:
            raise OrderClosedError(f"order {request.order_id!r} is {state}")
        return await self._dispatcher.submit(self._to_action(request))

    async def cancel(self, request: CancelRequest) -> asyncio.Future[ActionResult]:
        _check_order_id(request.order_id)
        state = self._orders.get_state(request.order_id)  # raises if unknown
        action = self._to_action(request)

        if state is OrderState.PENDING_NEW:  # nothing sent yet: cancel locally
            self._dispatcher.withdraw(request.order_id)
            self._orders.set_state(request.order_id, OrderState.CANCELLED)
            return _completed(ActionResult(action, ActionOutcome.CANCELLED_LOCALLY, 0.0))

        if state is not OrderState.LIVE:
            raise OrderClosedError(f"order {request.order_id!r} is {state}")
        self._orders.set_state(request.order_id, OrderState.CANCEL_PENDING)
        return await self._dispatcher.submit(action)

    def _to_action(self, request):
        return action_mapper.to_action(next(self._action_ids), request)


def _check_order_id(order_id: object) -> None:
    if not isinstance(order_id, str) or not _ORDER_ID.match(order_id):
        raise InvalidRequestError(f"invalid order id {order_id!r}")


def _check_quantity(quantity: object, required: bool) -> None:
    if quantity is None and not required:
        return
    if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
        raise InvalidRequestError(f"quantity must be a positive integer, got {quantity!r}")


def _check_price(price: object) -> None:
    if price is None:
        return
    if not isinstance(price, Decimal) or not price.is_finite() or price <= 0:
        raise InvalidRequestError(f"price must be a positive Decimal, got {price!r}")


def _completed(result: ActionResult) -> asyncio.Future[ActionResult]:
    future = asyncio.get_running_loop().create_future()
    future.set_result(result)
    return future
