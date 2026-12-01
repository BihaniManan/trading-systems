"""All settings of the executor in one place. The CLI fills this in."""

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class ExecutorConfig:
    # The exchange rule: at most `limit` actions in any rolling `window_s` seconds.
    limit: int = 10
    window_s: float = 1.0
    # Added to the limiter's window to absorb tiny timing jitter between taking a
    # permit and the exchange recording the action (see README). 2 ms = 0.2% throughput.
    safety_margin_s: float = 0.002
    max_queue: int = 10_000
    exchange_log_path: Path = Path("output/exchange_actions.csv")
    ack_latency_s: tuple[float, float] = (0.0, 0.05)  # simulated exchange round trip
    seed: int | None = None
