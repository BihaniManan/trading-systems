import asyncio
from datetime import timedelta

from market_data.services.duplicate_filter import DuplicateFilter
from market_data.services.tick_distributor import TickDistributor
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
        distributor = TickDistributor()
        infy_only = distributor.subscribe("a", ["INFY"])
        both = distributor.subscribe("b", ["INFY", "TCS"])

        distributor.publish(tick(1, instrument="INFY"))
        distributor.publish(tick(2, instrument="TCS"))
        distributor.publish(tick(3, instrument="WIPRO"))  # nobody subscribed

        assert infy_only.backlog == 1
        assert both.backlog == 2
        assert (await both.get()) is (await infy_only.get())  # same object, no copies
        assert distributor.instruments == {"INFY", "TCS"}

    asyncio.run(scenario())


def test_slow_strategy_loses_oldest_ticks_and_never_blocks_others():
    async def scenario():
        distributor = TickDistributor()
        slow = distributor.subscribe("slow", ["INFY"], capacity=3)
        fast = distributor.subscribe("fast", ["INFY"], capacity=100)

        for i in range(10):
            distributor.publish(tick(i, ltp=str(100 + i)))  # never awaits, so it cannot block

        assert slow.dropped == 7
        assert [str((await slow.get()).ltp) for _ in range(3)] == ["107", "108", "109"]
        assert fast.backlog == 10 and fast.dropped == 0

    asyncio.run(scenario())


def test_unsubscribed_strategy_receives_nothing_more():
    async def scenario():
        distributor = TickDistributor()
        sub = distributor.subscribe("a", ["INFY"])
        distributor.unsubscribe(sub)
        distributor.publish(tick(1))
        assert sub.backlog == 0
        assert distributor.instruments == frozenset()

    asyncio.run(scenario())
