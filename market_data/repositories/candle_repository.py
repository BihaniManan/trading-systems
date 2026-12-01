"""[4] REPOSITORY — persists completed candles.

Called by: services/market_data_service.py   (save)
           app.py                            (start / close)
Calls:     mappers/candle_mapper.py           (Candle -> CSV row)

`CandleRepository` is the interface the service depends on. `CsvCandleRepository`
is today's implementation; swapping to SQLite, Parquet or a message queue means
writing one new class with the same three methods. Nothing else changes.

CSV schema (UTC, ISO-8601):
    instrument,interval_start,open,high,low,close,volume,trades

How the CSV implementation behaves:
* `save()` never blocks: it puts the batch on an in-memory queue and returns.
  A background task writes queued batches in a worker thread
  (asyncio.to_thread), so the event loop, and tick processing, never waits on
  the disk.
* Every batch is flushed after writing. `close()` drains the queue, then
  fsyncs, so a clean shutdown leaves everything on disk.
* The header is written only when the file is new or empty: restarts append to
  the same file with the same schema.
* Only the one background task touches the file, so there is no concurrent access.
"""

import asyncio
import csv
import os
from pathlib import Path
from typing import Protocol, TextIO

from market_data.domain.models import Candle
from market_data.mappers import candle_mapper


class CandleRepository(Protocol):
    async def start(self) -> None: ...

    def save(self, candles: list[Candle]) -> None: ...

    async def close(self) -> None: ...


class CsvCandleRepository:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._queue: asyncio.Queue[list[Candle] | None] = asyncio.Queue()
        self._writer_task: asyncio.Task | None = None
        self._file: TextIO | None = None
        self._csv = None
        self.rows_written = 0

    async def start(self) -> None:
        await asyncio.to_thread(self._open_file)
        self._writer_task = asyncio.create_task(self._write_queued_batches(), name="csv-writer")

    def save(self, candles: list[Candle]) -> None:
        self._queue.put_nowait(candles)

    async def close(self) -> None:
        self._queue.put_nowait(None)  # end marker: the writer finishes everything before it
        await self._writer_task
        await asyncio.to_thread(self._close_file)

    async def _write_queued_batches(self) -> None:
        while (batch := await self._queue.get()) is not None:
            await asyncio.to_thread(self._write_rows, batch)

    # --- blocking file I/O: only ever runs in a worker thread -----------------------

    def _open_file(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        is_new = not self.path.exists() or self.path.stat().st_size == 0
        # newline="" + "\n" terminator: identical files on Windows and Linux.
        self._file = self.path.open("a", newline="", encoding="utf-8")
        self._csv = csv.writer(self._file, lineterminator="\n")
        if is_new:
            self._csv.writerow(candle_mapper.CSV_HEADER)
            self._file.flush()

    def _write_rows(self, candles: list[Candle]) -> None:
        self._csv.writerows(candle_mapper.to_csv_row(c) for c in candles)
        self._file.flush()
        self.rows_written += len(candles)

    def _close_file(self) -> None:
        self._file.flush()
        os.fsync(self._file.fileno())
        self._file.close()
