"""[3] SERVICE — sends every action to the exchange, never more than the limit allows.

Called by: handlers/order_handler.py      (submit, withdraw)
Calls:     services/rate_limiter.py        (one permit per action)
           gateways/exchange_gateway.py    (send)
           repositories/order_repository.py (record that an action was sent)

    submit() ──▶ FIFO queue ──▶ dispatcher loop:  take next action
                                                   wait for a permit   (rate_limiter)
                                                   send it immediately (gateway, no await between)
                                                   resolve the caller's future when acknowledged

Why ONE queue and ONE dispatcher for all action types
* Every placement, modification and cancellation takes a permit from the same
  limiter, so they share the 10-per-second budget by construction.
* A single dispatcher sends each order's actions in submission order (PLACE
  before its MODIFY before its CANCEL); several dispatchers could reorder them.
* One is enough: the exchange limit, not our code, is the bottleneck, and the
  dispatcher never waits for acknowledgements. It sends and moves straight on,
  so a slow exchange doesn't slow dispatching.

Backpressure: the queue is bounded. If producers outrun the limit for long enough
to fill it, `submit` waits instead of letting memory grow without limit.
"""

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from order_executor.domain.errors import ExecutorClosedError
from order_executor.domain.models import ActionOutcome, ActionResult, OrderAction
from order_executor.gateways.exchange_gateway import ExchangeGateway
from order_executor.repositories.order_repository import OrderRepository
from order_executor.services.rate_limiter import SlidingWindowRateLimiter


@dataclass(eq=False)
class QueuedAction:
    action: OrderAction
    enqueued_at: float
    result: asyncio.Future = field(repr=False)
    withdrawn: bool = False


_STOP = object()  # placed on the queue by stop(): everything before it is still sent


class DispatchService:
    def __init__(
        self,
        limiter: SlidingWindowRateLimiter,
        gateway: ExchangeGateway,
        orders: OrderRepository,
        max_queue: int = 10_000,
        clock: Callable[[], float] = time.perf_counter,
    ) -> None:
        self._limiter = limiter
        self._gateway = gateway
        self._orders = orders
        self._clock = clock
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=max_queue)
        self._queued_by_order: dict[str, list[QueuedAction]] = {}  # not yet taken by dispatcher
        self._awaiting_ack: set[asyncio.Future] = set()
        self._dispatcher: asyncio.Task | None = None
        self.sent = 0
        self.withdrawn = 0

    @property
    def queued(self) -> int:
        return self._queue.qsize()

    # --- lifecycle -------------------------------------------------------------------

    def start(self) -> None:
        self._gateway.open()
        self._dispatcher = asyncio.create_task(self._dispatch_loop(), name="dispatcher")

    async def stop(self) -> None:
        """Sends everything already queued (still within the limit), waits for the
        acknowledgements, fails anything submitted after the stop, closes the gateway."""
        await self._queue.put(_STOP)
        await self._dispatcher
        while not self._queue.empty():
            item = self._queue.get_nowait()
            if item is not _STOP:
                _set_exception(item.result, ExecutorClosedError("stopped before dispatch"))
        if self._awaiting_ack:
            await asyncio.wait(self._awaiting_ack)
        self._gateway.close()

    # --- called by the handler -------------------------------------------------------

    async def submit(self, action: OrderAction) -> asyncio.Future[ActionResult]:
        """Queues the action and returns a future that resolves once it is acknowledged."""
        item = QueuedAction(action, self._clock(), asyncio.get_running_loop().create_future())
        self._queued_by_order.setdefault(action.order_id, []).append(item)
        await self._queue.put(item)  # waits only if the queue is full
        return item.result

    def withdraw(self, order_id: str) -> int:
        """Drops every still-queued action of an order (used when it is cancelled before
        anything was sent). They are skipped by the dispatcher and cost no permit."""
        items = self._queued_by_order.pop(order_id, [])
        for item in items:
            item.withdrawn = True
            self._resolve(item, ActionOutcome.WITHDRAWN, self._clock())
        self.withdrawn += len(items)
        return len(items)

    # --- the dispatcher ---------------------------------------------------------------

    async def _dispatch_loop(self) -> None:
        while (item := await self._queue.get()) is not _STOP:
            if item.withdrawn:
                continue
            action = item.action
            self._forget_queued(item)
            self._orders.record_dispatch(action)  # committed: a cancel now needs a real CANCEL

            await self._limiter.acquire()
            ack = self._gateway.send(action)  # immediately after the permit
            self.sent += 1

            self._awaiting_ack.add(ack)
            ack.add_done_callback(lambda done, item=item: self._on_ack(item, done))

    def _forget_queued(self, item: QueuedAction) -> None:
        order_id = item.action.order_id
        still_queued = self._queued_by_order[order_id]
        still_queued.remove(item)
        if not still_queued:
            del self._queued_by_order[order_id]

    def _on_ack(self, item: QueuedAction, ack: asyncio.Future) -> None:
        self._awaiting_ack.discard(ack)
        if ack.exception() is not None:
            _set_exception(item.result, ack.exception())
        else:
            self._resolve(item, ActionOutcome.SENT, ack.result())

    def _resolve(self, item: QueuedAction, outcome: ActionOutcome, at: float) -> None:
        if not item.result.done():
            item.result.set_result(ActionResult(item.action, outcome, at - item.enqueued_at))


def _set_exception(future: asyncio.Future, error: BaseException) -> None:
    if not future.done():
        future.set_exception(error)
