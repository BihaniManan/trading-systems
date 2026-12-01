"""[4] REPOSITORY — CSV log of every action the exchange received.

Called by: gateways/simulated_exchange.py
Calls:     mappers/action_mapper.py   (OrderAction -> CSV row)

CSV schema:
    seq,received_at_utc,elapsed_s,action,order_id,symbol,side,quantity,price
`elapsed_s` comes from the same high-resolution monotonic clock as the rate
limiter and is what the rolling-window check uses; `received_at_utc` is for humans.

Each row is written and flushed immediately. At most ~10 rows per second, so
this costs next to nothing, and the log stays complete even if the process dies.
A new log is started for every run.
"""

import csv
from datetime import datetime
from pathlib import Path
from typing import TextIO

from order_executor.domain.models import OrderAction
from order_executor.mappers import action_mapper


class CsvActionLogRepository:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._file: TextIO | None = None
        self._csv = None
        self.rows = 0

    def open(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._file = self.path.open("w", newline="", encoding="utf-8")
        self._csv = csv.writer(self._file, lineterminator="\n")
        self._csv.writerow(action_mapper.CSV_HEADER)

    def record(self, elapsed_s: float, received_at: datetime, action: OrderAction) -> None:
        self.rows += 1
        self._csv.writerow(action_mapper.to_csv_row(self.rows, elapsed_s, received_at, action))
        self._file.flush()

    def close(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None
