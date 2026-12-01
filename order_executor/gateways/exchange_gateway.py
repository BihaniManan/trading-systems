"""GATEWAY — the interface to the exchange.

Called by: services/dispatch_service.py

The dispatch service depends only on this interface. Today the implementation
is gateways/simulated_exchange.py; connecting to a real exchange means writing
one new class with these three methods. Nothing else changes.

`send` must be synchronous: it puts the request on the wire immediately (no
await between taking a rate-limit permit and sending) and returns a future for
the acknowledgement, so the dispatcher never waits for a reply.
"""

import asyncio
from typing import Protocol

from order_executor.domain.models import OrderAction


class ExchangeGateway(Protocol):
    def open(self) -> None: ...

    def send(self, action: OrderAction) -> asyncio.Future[float]: ...

    def close(self) -> None: ...
