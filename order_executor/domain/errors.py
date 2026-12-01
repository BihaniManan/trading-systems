"""DOMAIN — errors raised to producers. None of these ever reaches the exchange."""


class OrderExecutorError(Exception):
    pass


class InvalidRequestError(OrderExecutorError):
    """A field is missing or out of range (e.g. quantity <= 0)."""


class UnknownOrderError(OrderExecutorError):
    pass


class DuplicateOrderError(OrderExecutorError):
    pass


class OrderClosedError(OrderExecutorError):
    """The order is cancelled, or a cancel is already queued: it can't be changed."""


class ExecutorClosedError(OrderExecutorError):
    pass
