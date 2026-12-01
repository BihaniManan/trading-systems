from datetime import timedelta
from decimal import Decimal

from market_data.services.candle_aggregator import CandleAggregator
from tests.market_data.helpers import T0, tick


def aggregator(lateness_s: float = 2) -> CandleAggregator:
    return CandleAggregator(allowed_lateness=timedelta(seconds=lateness_s))


def test_ohlcv_of_one_minute():
    agg = aggregator()
    for t in [tick(1, "100", 5), tick(10, "105", 2), tick(20, "95", 3), tick(50, "101", 1)]:
        assert agg.add(t) == []

    [candle] = agg.add(tick(62.5, "200"))  # watermark 00:60.5 closes the 09:15 candle

    assert candle.start == T0
    assert (candle.open, candle.high, candle.low, candle.close) == tuple(
        Decimal(p) for p in ("100", "105", "95", "101")
    )
    assert candle.volume == 11
    assert candle.trades == 4


def test_interval_boundaries_are_half_open():
    agg = aggregator(lateness_s=0)
    agg.add(tick(59.999, "1"))
    [closed] = agg.add(tick(60.000, "2"))  # exactly 09:16:00.000 belongs to the next candle

    assert closed.close == Decimal("1") and closed.trades == 1
    [next_candle] = agg.flush()
    assert next_candle.start == T0 + timedelta(minutes=1)
    assert next_candle.open == Decimal("2")


def test_out_of_order_tick_within_lateness_is_used_and_ordered_by_timestamp():
    agg = aggregator(lateness_s=2)
    agg.add(tick(30, "100"))
    agg.add(tick(60.5, "300", instrument="TCS"))  # newer tick moves the clock past 09:16
    agg.add(tick(10, "90"))  # arrives late, but only 1.5 s behind the watermark limit
    agg.add(tick(59, "110"))

    [infy, *_] = agg.add(tick(62.5, "1", instrument="TCS"))

    assert infy.instrument == "INFY"
    assert infy.open == Decimal("90")  # earliest timestamp, even though it arrived later
    assert infy.close == Decimal("110")
    assert infy.trades == 3


def test_tick_for_an_already_written_candle_is_dropped_and_counted():
    agg = aggregator(lateness_s=1)
    agg.add(tick(10, "100"))
    assert len(agg.add(tick(61.5, "100"))) == 1  # 09:15 candle is final

    assert agg.add(tick(30, "999")) == []

    assert agg.late_ticks == 1
    assert agg.flush()[0].high == Decimal("100")  # the late price changed nothing


def test_quiet_instrument_is_closed_by_the_shared_exchange_clock():
    agg = aggregator(lateness_s=1)
    agg.add(tick(5, "100", instrument="INFY"))  # INFY then goes quiet

    closed = agg.add(tick(70, "50", instrument="TCS"))

    assert [c.instrument for c in closed] == ["INFY"]


def test_instruments_are_aggregated_independently():
    agg = aggregator()
    agg.add(tick(1, "100", 1, instrument="INFY"))
    agg.add(tick(2, "3000", 7, instrument="TCS"))

    candles = {c.instrument: c for c in agg.flush()}

    assert candles["INFY"].volume == 1 and candles["TCS"].volume == 7
    assert candles["TCS"].open == Decimal("3000")


def test_flush_emits_open_candles_in_time_order_and_empties_state():
    agg = aggregator(lateness_s=120)  # nothing closes on its own
    agg.add(tick(61, instrument="TCS"))
    agg.add(tick(1, instrument="INFY"))

    flushed = agg.flush()

    assert [(c.instrument, c.start) for c in flushed] == [
        ("INFY", T0), ("TCS", T0 + timedelta(minutes=1))
    ]
    assert agg.open_candles == 0
