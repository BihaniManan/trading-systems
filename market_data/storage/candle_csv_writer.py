"""Repository layer: persists completed candles to CSV.

Schema (one row per instrument per minute, times in UTC ISO-8601):
    instrument,interval_start,open,high,low,close,volume,trades

* The header is written only when the file is new or empty, so restarts append
  to the same file with a consistent schema.
* Every batch is flushed as soon as it is written. On close the file is also
  fsync'ed, so a clean shutdown leaves everything on disk.
* All file I/O runs in a worker thread (asyncio.to_thread), so the event loop,
  and therefore tick processing, never waits on the disk.
* Only one task ever calls this writer, so there is no concurrent file access.
"""

import asyncio
import csv
import os
from datetime import datetime
from pathlib import Path
from typing import TextIO

from market_data.domain import Candle

FIELDS = ["instrument", "interval_start", "open", "high", "low", "close", "volume", "trades"]


def candle_to_row(candle: Candle) -> list[str]:
    """Mapper from domain Candle to CSV row."""
    return [
        candle.instrument,
        _iso_utc(candle.start),
        str(candle.open),
        str(candle.high),
        str(candle.low),
        str(candle.close),
        str(candle.volume),
        str(candle.trades),
    ]


def _iso_utc(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


class CandleCsvWriter:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._file: TextIO | None = None
        self._writer = None
        self.rows_written = 0

    async def open(self) -> None:
        await asyncio.to_thread(self._open_sync)

    async def write(self, candles: list[Candle]) -> None:
        if candles:
            await asyncio.to_thread(self._write_sync, candles)

    async def close(self) -> None:
        await asyncio.to_thread(self._close_sync)

    def _open_sync(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        is_new = not self.path.exists() or self.path.stat().st_size == 0
        # newline="" lets the csv module write \r\n-free, identical files on Windows and Linux.
        self._file = self.path.open("a", newline="", encoding="utf-8")
        self._writer = csv.writer(self._file, lineterminator="\n")
        if is_new:
            self._writer.writerow(FIELDS)
            self._file.flush()

    def _write_sync(self, candles: list[Candle]) -> None:
        self._writer.writerows(candle_to_row(c) for c in candles)
        self._file.flush()
        self.rows_written += len(candles)

    def _close_sync(self) -> None:
        if self._file is None:
            return
        self._file.flush()
        os.fsync(self._file.fileno())
        self._file.close()
        self._file = None
