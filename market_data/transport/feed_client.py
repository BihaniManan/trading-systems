"""[1] TRANSPORT — keeps ONE WebSocket connection to the feed alive (the "route" layer).

Called by: app.py                     (run)
Calls:     handlers/tick_handler.py   (once per raw message)

This layer knows only about sockets and raw messages, never about ticks or
candles. To consume from Kafka or a file instead, replace only this class.

* Subscribes once for the union of instruments every consumer needs, so there
  is a single upstream connection however many strategies exist.
* Reconnects forever with exponential backoff (0.2 s doubling up to 5 s) and full
  jitter (a random delay up to the current backoff), so many clients don't
  reconnect in lockstep after a shared outage. Backoff resets once connected.
* The message callback is synchronous and fast, so reading the socket is never
  held up by downstream work.
"""

import asyncio
import json
import logging
import random
from collections.abc import Callable, Iterable

from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

logger = logging.getLogger(__name__)


class FeedClient:
    def __init__(
        self,
        url: str,
        instruments: Iterable[str],
        on_message: Callable[[str | bytes], None],
        initial_backoff_s: float = 0.2,
        max_backoff_s: float = 5.0,
    ) -> None:
        self._url = url
        self._instruments = sorted(set(instruments))
        self._on_message = on_message
        self._initial_backoff_s = initial_backoff_s
        self._max_backoff_s = max_backoff_s
        self.connections = 0

    async def run(self) -> None:
        backoff = self._initial_backoff_s
        while True:
            try:
                async with connect(self._url, open_timeout=5) as socket:
                    await self._subscribe(socket)
                    backoff = self._initial_backoff_s
                    async for raw in socket:
                        self._on_message(raw)
                logger.warning("feed closed the connection")
            except (OSError, TimeoutError, WebSocketException) as exc:
                logger.warning("feed connection failed: %s", exc or type(exc).__name__)

            delay = random.uniform(0, backoff)
            logger.info("reconnecting in %.2fs", delay)
            await asyncio.sleep(delay)
            backoff = min(backoff * 2, self._max_backoff_s)

    async def _subscribe(self, socket) -> None:
        await socket.send(json.dumps({"action": "subscribe", "instruments": self._instruments}))
        self.connections += 1
        logger.info("connected to %s, subscribed to %s", self._url, self._instruments)
