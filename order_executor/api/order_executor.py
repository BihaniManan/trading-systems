"""[1] API — the entry point producers call (the "route" layer).

Called by: producers (see demo.py)
Calls:     handlers/order_handler.py

Thin on purpose: each method only packs its arguments into a request object
and passes it to the handler, exactly like an HTTP route. To expose the
executor over HTTP or gRPC later, put that on top of this class; nothing below
it changes.

Each method returns as soon as the action is QUEUED, with a future that
resolves when the exchange acknowledges it. Producers never block on the rate
limit; they block only if the queue is full (backpressure).

    async with build_executor(config) as executor:
        placed = await executor.place("ord-1", "INFY", Side.BUY, 10, Decimal("1500"))
        result = await placed        # ActionResult(outcome=SENT, queued_for_s=...)
"""

import asyncio
from decimal import Decimal

from order_executor.domain.errors import ExecutorClosedError
from order_executor.domain.models import ActionResult, Side
from order_executor.domain.requests import CancelRequest, ModifyRequest, PlaceRequest
from order_executor.handlers.order_handler import OrderHandler
from order_executor.services.dispatch_service import DispatchService


class OrderExecutor:
    def __init__(self, handler: OrderHandler, dispatcher: DispatchService) -> None:
        self._handler = handler
        self._dispatcher = dispatcher
        self._closed = False

    # --- order actions -----------------------------------------------------------------

    async def place(
        self, order_id: str, symbol: str, side: Side, quantity: int, price: Decimal | None = None
    ) -> asyncio.Future[ActionResult]:
        self._ensure_open()
        return await self._handler.place(PlaceRequest(order_id, symbol, side, quantity, price))

    async def modify(
        self, order_id: str, quantity: int | None = None, price: Decimal | None = None
    ) -> asyncio.Future[ActionResult]:
        self._ensure_open()
        return await self._handler.modify(ModifyRequest(order_id, quantity, price))

    async def cancel(self, order_id: str) -> asyncio.Future[ActionResult]:
        self._ensure_open()
        return await self._handler.cancel(CancelRequest(order_id))

    # --- lifecycle -----------------------------------------------------------------

    async def start(self) -> None:
        self._dispatcher.start()

    async def close(self) -> None:
        """Stops accepting actions, sends everything already queued, then closes."""
        if not self._closed:
            self._closed = True
            await self._dispatcher.stop()

    async def __aenter__(self) -> "OrderExecutor":
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    # --- monitoring -----------------------------------------------------------------

    @property
    def queued(self) -> int:
        return self._dispatcher.queued

    @property
    def sent(self) -> int:
        return self._dispatcher.sent

    @property
    def withdrawn(self) -> int:
        return self._dispatcher.withdrawn

    def _ensure_open(self) -> None:
        if self._closed:
            raise ExecutorClosedError("executor is closed")
