"""COMPOSITION ROOT — the only place that knows how the layers connect.

    producers
       │  place / modify / cancel
    [1] api/order_executor.py          entry point
       │  PlaceRequest / ModifyRequest / CancelRequest
    [2] handlers/order_handler.py      validate; check order state in [4] order_repository
       │  OrderAction
    [3] services/dispatch_service.py   FIFO queue + one dispatcher
       ├─ services/rate_limiter.py     one permit per action (10 / rolling second)
       │
       ▼
    gateways/simulated_exchange.py     ──▶ [4] repositories/action_log_repository.py (CSV)

Built bottom-up: each layer receives the layer below it. Swap the gateway for
a real exchange, or a repository for SQLite, here and only here.
"""

from order_executor.api.order_executor import OrderExecutor
from order_executor.config import ExecutorConfig
from order_executor.gateways.simulated_exchange import SimulatedExchange
from order_executor.handlers.order_handler import OrderHandler
from order_executor.repositories.action_log_repository import CsvActionLogRepository
from order_executor.repositories.order_repository import OrderRepository
from order_executor.services.dispatch_service import DispatchService
from order_executor.services.rate_limiter import SlidingWindowRateLimiter


def build_executor(config: ExecutorConfig) -> OrderExecutor:
    # [4] repositories + gateway
    orders = OrderRepository()
    exchange = SimulatedExchange(
        CsvActionLogRepository(config.exchange_log_path),
        ack_latency_s=config.ack_latency_s,
        seed=config.seed,
    )

    # [3] services
    limiter = SlidingWindowRateLimiter(config.limit, config.window_s + config.safety_margin_s)
    dispatcher = DispatchService(limiter, exchange, orders, max_queue=config.max_queue)

    # [2] handler -> [1] api
    return OrderExecutor(OrderHandler(orders, dispatcher), dispatcher)
