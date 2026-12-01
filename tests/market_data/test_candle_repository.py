import asyncio
from decimal import Decimal

from market_data.domain.models import Candle
from market_data.repositories.candle_repository import CsvCandleRepository
from tests.market_data.helpers import T0


def candle(instrument: str) -> Candle:
    p = Decimal("25999.50")
    return Candle(instrument, T0, p, p, p, p, volume=25, trades=1)


def test_header_is_written_once_and_rows_survive_restarts(tmp_path):
    path = tmp_path / "nested" / "candles.csv"

    async def write_session(instrument: str):
        repository = CsvCandleRepository(path)
        await repository.start()
        repository.save([candle(instrument)])  # returns at once; written in the background
        await repository.close()  # drains, flushes and fsyncs

    asyncio.run(write_session("INFY"))
    asyncio.run(write_session("TCS"))  # e.g. after a restart

    assert path.read_text().splitlines() == [
        "instrument,interval_start,open,high,low,close,volume,trades",
        "INFY,2026-11-17T09:15:00Z,25999.50,25999.50,25999.50,25999.50,25,1",
        "TCS,2026-11-17T09:15:00Z,25999.50,25999.50,25999.50,25999.50,25,1",
    ]
