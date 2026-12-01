"""MAPPER — request -> OrderAction, and OrderAction -> CSV row.

Used by: handlers/order_handler.py               (to_action)
         repositories/action_log_repository.py   (to_csv_row)
"""

from datetime import datetime

from order_executor.domain.models import ActionType, OrderAction
from order_executor.domain.requests import CancelRequest, ModifyRequest, PlaceRequest

CSV_HEADER = [
    "seq", "received_at_utc", "elapsed_s", "action", "order_id", "symbol", "side", "quantity",
    "price",
]


def to_action(
    action_id: int, request: PlaceRequest | ModifyRequest | CancelRequest
) -> OrderAction:
    match request:
        case PlaceRequest():
            return OrderAction(
                action_id, ActionType.PLACE, request.order_id, symbol=request.symbol,
                side=request.side, quantity=request.quantity, price=request.price,
            )
        case ModifyRequest():
            return OrderAction(
                action_id, ActionType.MODIFY, request.order_id,
                quantity=request.quantity, price=request.price,
            )
        case CancelRequest():
            return OrderAction(action_id, ActionType.CANCEL, request.order_id)
    raise TypeError(f"unsupported request {request!r}")


def to_csv_row(seq: int, elapsed_s: float, received_at: datetime, action: OrderAction) -> list:
    return [
        seq,
        received_at.isoformat(timespec="microseconds").replace("+00:00", "Z"),
        f"{elapsed_s:.6f}",
        action.action_type.value,
        action.order_id,
        action.symbol or "",
        action.side.value if action.side else "",
        "" if action.quantity is None else action.quantity,
        "" if action.price is None else action.price,
    ]
