"""The Trade Order Executor.

    producers ──place/modify/cancel──▶ OrderBook check ──▶ FIFO queue ──▶ dispatcher
                                         (reject locally)                    │
                                                         limiter.acquire() ◀─┤ one permit per action
                                                         exchange.send()   ◀─┘ no await in between

Design decisions
* ONE queue and ONE dispatcher for all action types. Every exchange-bound
  action takes a permit from the same limiter, so placements, modifications and
  cancellations share the 10-per-second budget by construction.
* A single dispatcher also keeps each order's actions in submission order:
  PLACE is always sent before its MODIFY, which is sent before its CANCEL.
  Several dispatchers could reorder them.
* One dispatcher is enough. Throughput is capped by the exchange limit (10/s),
  not by us, and the dispatcher never waits for an acknowledgement: it sends
  and immediately moves on. A slow exchange therefore doesn't slow dispatching.
* Producers never block on the rate limit. `place()` etc. return as soon as the
  action is queued, with a future that resolves once it is dispatched and
  acknowledged. Producers only wait if the queue itself is full (bounded queue
  = backpressure instead of unbounded memory growth).
* Actions that arrive faster than 10/s simply wait in the queue and go out in
  the next window(s), in FIFO order.
"""

import asyncio
import itertools
import logging
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal

from order_executor.domain import (
    ActionOutcome,
    ActionResult,
    ActionType,
    ExecutorClosedError,
    OrderAction,
    Side,
)
from order_executor.exchange import SimulatedExchange
from order_executor.order_book import OrderBook
from order_executor.rate_limiter import SlidingWindowRateLimiter

logger = logging.getLogger(__name__)


@dataclass(eq=False)
class _Pending:
    action: OrderAction
    enqueued_at: float
    future: asyncio.Future = field(repr=False)
    withdrawn: bool = False


_STOP = object()


class OrderExecutor:
    def __init__(
        self,
        exchange: SimulatedExchange,
        limiter: SlidingWindowRateLimiter,
        max_queue: int = 10_000,
        clock: Callable[[], float] = time.perf_counter,
    ) -> None:
        self._exchange = exchange
        self._limiter = limiter
        self._clock = clock
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=max_queue)
        self._book = OrderBook()
        self._ids = itertools.count(1)
        self._dispatcher: asyncio.Task | None = None
        self._awaiting_ack: set[asyncio.Future] = set()
        self._closed = False
        self.sent: Counter[ActionType] = Counter()
        self.withdrawn = 0

    # ----- lifecycle --------------------------------------------------------

    async def start(self) -> None:
        self._exchange.open()
        self._dispatcher = asyncio.create_task(self._dispatch_loop(), name="dispatcher")

    async def close(self) -> None:
        """Stops accepting actions, sends everything already queued (still within the
        limit), waits for the acknowledgements, then closes the exchange log."""
        if self._closed:
            return
        self._closed = True
        await self._queue.put(_STOP)
        await self._dispatcher
        self._fail_leftovers()
        if self._awaiting_ack:
            await asyncio.wait(self._awaiting_ack)
        self._exchange.close()

    async def __aenter__(self) -> "OrderExecutor":
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    @property
    def queued(self) -> int:
        return self._queue.qsize()

    # ----- public API: each returns once queued; await the future for the result ---

    async def place(
        self, order_id: str, symbol: str, side: Side, quantity: int, price: Decimal | None = None
    ) -> asyncio.Future[ActionResult]:
        pending = self._new_pending(
            ActionType.PLACE, order_id, symbol=symbol, side=side, quantity=quantity, price=price
        )
        self._book.add_place(order_id, pending)
        return await self._enqueue(pending)

    async def modify(
        self, order_id: str, quantity: int | None = None, price: Decimal | None = None
    ) -> asyncio.Future[ActionResult]:
        pending = self._new_pending(ActionType.MODIFY, order_id, quantity=quantity, price=price)
        self._book.add_modify(order_id, pending)
        return await self._enqueue(pending)

    async def cancel(self, order_id: str) -> asyncio.Future[ActionResult]:
        pending = self._new_pending(ActionType.CANCEL, order_id)
        withdrawn = self._book.add_cancel(order_id, pending)
        if not withdrawn:
            return await self._enqueue(pending)
        # Nothing for this order has reached the exchange: drop it all locally.
        for item in withdrawn:
            item.withdrawn = True
            self._resolve(item, ActionOutcome.WITHDRAWN)
        self.withdrawn += len(withdrawn)
        self._resolve(pending, ActionOutcome.CANCELLED_LOCALLY)
        return pending.future

    # ----- internals --------------------------------------------------------

    def _new_pending(self, action_type: ActionType, order_id: str, **fields) -> _Pending:
        if self._closed:
            raise ExecutorClosedError("executor is closed")
        action = OrderAction(next(self._ids), action_type, order_id, **fields)
        future = asyncio.get_running_loop().create_future()
        return _Pending(action, self._clock(), future)

    async def _enqueue(self, pending: _Pending) -> asyncio.Future[ActionResult]:
        await self._queue.put(pending)  # waits only when the queue is full
        return pending.future

    async def _dispatch_loop(self) -> None:
        while True:
            item = await self._queue.get()
            if item is _STOP:
                return
            if item.withdrawn:
                continue  # its order was cancelled before it was sent; costs no permit
            action = item.action
            self._book.on_dispatch(action.order_id, action.action_type, item)
            await self._limiter.acquire()
            ack = self._exchange.send(action)  # immediately after the permit
            self.sent[action.action_type] += 1
            self._awaiting_ack.add(ack)
            ack.add_done_callback(lambda f, item=item: self._on_ack(item, f))

    def _on_ack(self, item: _Pending, ack: asyncio.Future) -> None:
        self._awaiting_ack.discard(ack)
        if item.future.done():
            return
        if ack.exception() is not None:
            item.future.set_exception(ack.exception())
        else:
            self._resolve(item, ActionOutcome.SENT, dispatched_at=ack.result())

    def _resolve(
        self, item: _Pending, outcome: ActionOutcome, dispatched_at: float | None = None
    ) -> None:
        if not item.future.done():
            waited = (dispatched_at if dispatched_at is not None else self._clock())
            item.future.set_result(ActionResult(item.action, outcome, waited - item.enqueued_at))

    def _fail_leftovers(self) -> None:
        """Anything that slipped into the queue after the stop marker is not sent."""
        while not self._queue.empty():
            item = self._queue.get_nowait()
            if item is not _STOP and not item.future.done():
                item.future.set_exception(ExecutorClosedError("executor closed before dispatch"))
