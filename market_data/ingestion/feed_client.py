"""Transport layer: keeps ONE WebSocket connection to the feed alive.

* Subscribes once for the union of instruments every consumer needs, so there
  is a single upstream connection however many strategies exist.
* Reconnects forever with exponential backoff and full jitter (random delay up
  to the current backoff). Jitter stops many clients reconnecting in lockstep
  after a shared outage. Backoff resets after a successful connection.
* Each message is handed to a synchronous callback. The callback does only
  fast, non-blocking work, so reading from the socket is never held up.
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
        initial_backoff: float = 0.2,
        max_backoff: float = 5.0,
    ) -> None:
        self._url = url
        self._instruments = sorted(set(instruments))
        self._on_message = on_message
        self._initial_backoff = initial_backoff
        self._max_backoff = max_backoff
        self.connections = 0

    async def run(self) -> None:
        backoff = self._initial_backoff
        while True:
            try:
                async with connect(self._url, open_timeout=5) as socket:
                    subscribe = {"action": "subscribe", "instruments": self._instruments}
                    await socket.send(json.dumps(subscribe))
                    self.connections += 1
                    backoff = self._initial_backoff
                    logger.info("connected to %s, subscribed to %s", self._url, self._instruments)
                    async for message in socket:
                        self._on_message(message)
                logger.warning("feed closed the connection")
            except (OSError, TimeoutError, WebSocketException) as exc:
                logger.warning("feed connection failed: %s", exc or type(exc).__name__)
            delay = random.uniform(0, backoff)
            logger.info("reconnecting in %.2fs", delay)
            await asyncio.sleep(delay)
            backoff = min(backoff * 2, self._max_backoff)
