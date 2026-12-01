"""LOCAL PUBLISHER — a WebSocket server that stands in for the exchange feed.

A separate system from the consumer: it shares no code with the layers, only the
wire format. Run on its own with `python -m market_data publisher`.

Protocol
    client -> server   {"action": "subscribe", "instruments": ["INFY", "TCS"]}
    server -> client   {"instrument": "INFY", "timestamp": "...Z", "ltp": 1525.4, "ltq": 25}
A client that has not subscribed yet receives nothing.

Fault injection (all optional), so the consumer's handling can be seen working:
    duplicate_rate     the same tick is sent twice
    out_of_order_rate  a tick is held back and sent after the next one
    malformed_rate     a broken message is sent
    disconnect_every   every client is disconnected every N seconds
"""

import asyncio
import contextlib
import json
import logging
import random
from dataclasses import dataclass

from websockets.asyncio.server import ServerConnection, broadcast, serve
from websockets.exceptions import ConnectionClosed

from market_data.publisher.tick_generator import ExchangeClock, TickGenerator

logger = logging.getLogger(__name__)

_MALFORMED = [
    "not json at all",
    '{"instrument": "INFY", "timestamp": "2026-11-17T09:15:00.125Z", "ltp": -5, "ltq": 10}',
    '{"instrument": "TCS", "ltp": 3480.1, "ltq": 3}',
    "[1, 2, 3]",
]


@dataclass(frozen=True)
class FaultConfig:
    duplicate_rate: float = 0.0
    out_of_order_rate: float = 0.0
    malformed_rate: float = 0.0
    disconnect_every: float = 0.0  # seconds; 0 disables


class FeedPublisher:
    def __init__(
        self,
        generator: TickGenerator,
        clock: ExchangeClock,
        ticks_per_second: float,
        faults: FaultConfig = FaultConfig(),
        seed: int | None = None,
    ) -> None:
        self._generator = generator
        self._clock = clock
        self._interval = 1.0 / ticks_per_second
        self._faults = faults
        self._random = random.Random(seed)
        self._subscriptions: dict[ServerConnection, frozenset[str]] = {}
        self._held_back: dict | None = None
        self.port: int | None = None
        self.ticks_sent = 0

    async def run(self, host: str, port: int, ready: asyncio.Event | None = None) -> None:
        async with serve(self._handle_client, host, port) as server:
            self.port = server.sockets[0].getsockname()[1]
            logger.info("publisher listening on ws://%s:%d", host, self.port)
            if ready is not None:
                ready.set()
            tasks = [asyncio.create_task(self._produce())]
            if self._faults.disconnect_every > 0:
                tasks.append(asyncio.create_task(self._disconnect_periodically()))
            try:
                await asyncio.gather(*tasks)
            finally:
                for task in tasks:
                    task.cancel()

    async def _handle_client(self, connection: ServerConnection) -> None:
        self._subscriptions[connection] = frozenset()
        try:
            async for message in connection:
                with contextlib.suppress(ValueError, TypeError, KeyError):
                    request = json.loads(message)
                    if request["action"] == "subscribe":
                        instruments = frozenset(request["instruments"])
                        self._subscriptions[connection] = instruments
                        logger.info("client subscribed to %s", sorted(instruments))
        except ConnectionClosed:
            pass
        finally:
            self._subscriptions.pop(connection, None)

    async def _produce(self) -> None:
        while True:
            await asyncio.sleep(self._interval)
            tick = self._generator.next_tick(self._clock.now())
            for message in self._apply_faults(tick):
                self._send(message)

    def _apply_faults(self, tick: dict) -> list[tuple[str | None, str]]:
        """Returns (instrument, message) pairs to send; instrument None means 'everyone'."""
        out: list[tuple[str | None, str]] = []
        if self._random.random() < self._faults.malformed_rate:
            out.append((None, self._random.choice(_MALFORMED)))

        if self._held_back is None and self._random.random() < self._faults.out_of_order_rate:
            self._held_back = tick  # will be sent after the next, newer tick
            return out

        out.append((tick["instrument"], json.dumps(tick)))
        if self._random.random() < self._faults.duplicate_rate:
            out.append((tick["instrument"], json.dumps(tick)))
        if self._held_back is not None:
            late = self._held_back
            self._held_back = None
            out.append((late["instrument"], json.dumps(late)))
        return out

    def _send(self, item: tuple[str | None, str]) -> None:
        instrument, message = item
        receivers = [
            conn
            for conn, subscribed in self._subscriptions.items()
            if subscribed and (instrument is None or instrument in subscribed)
        ]
        # broadcast() never awaits: one slow client cannot hold up the others.
        broadcast(receivers, message)
        self.ticks_sent += 1

    async def _disconnect_periodically(self) -> None:
        while True:
            await asyncio.sleep(self._faults.disconnect_every)
            if self._subscriptions:
                logger.info("publisher: dropping %d client(s) (fault injection)",
                            len(self._subscriptions))
            for connection in list(self._subscriptions):
                await connection.close(code=1012, reason="simulated restart")
