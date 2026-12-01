import asyncio
from datetime import timedelta

from market_data.distribution.tick_bus import TickBus
from market_data.ingestion.duplicate_filter import DuplicateFilter
from tests.market_data.helpers import tick


def test_exact_replay_is_a_duplicate_but_a_different_trade_is_not():
    dedup = DuplicateFilter(retention=timedelta(minutes=2))

    assert not dedup.is_duplicate(tick(1, "100", 5))
    assert dedup.is_duplicate(tick(1, "100", 5))
    assert not dedup.is_duplicate(tick(1, "100", 6))  # same time and price, other quantity


def test_duplicate_memory_is_bounded_by_exchange_time():
    dedup = DuplicateFilter(retention=timedelta(seconds=10))
    for second in range(100):
        dedup.is_duplicate(tick(second))

    assert len(dedup) <= 11


def test_ticks_are_routed_only_to_interested_strategies():
    async def scenario():
        bus = TickBus()
        infy_only = bus.subscribe("a", ["INFY"])
        both = bus.subscribe("b", ["INFY", "TCS"])

        bus.publish(tick(1, instrument="INFY"))
        bus.publish(tick(2, instrument="TCS"))
        bus.publish(tick(3, instrument="WIPRO"))  # nobody subscribed

        assert infy_only.backlog == 1
        assert both.backlog == 2
        assert (await both.get()) is (await infy_only.get())  # same object, no copies
        assert bus.instruments == {"INFY", "TCS"}

    asyncio.run(scenario())


def test_slow_strategy_loses_oldest_ticks_and_never_blocks_others():
    async def scenario():
        bus = TickBus()
        slow = bus.subscribe("slow", ["INFY"], capacity=3)
        fast = bus.subscribe("fast", ["INFY"], capacity=100)

        for i in range(10):
            bus.publish(tick(i, ltp=str(100 + i)))  # never awaits, so it cannot block

        assert slow.dropped == 7
        assert [str((await slow.get()).ltp) for _ in range(3)] == ["107", "108", "109"]
        assert fast.backlog == 10 and fast.dropped == 0

    asyncio.run(scenario())


def test_unsubscribed_strategy_receives_nothing_more():
    async def scenario():
        bus = TickBus()
        sub = bus.subscribe("a", ["INFY"])
        bus.unsubscribe(sub)
        bus.publish(tick(1))
        assert sub.backlog == 0
        assert bus.instruments == frozenset()

    asyncio.run(scenario())
