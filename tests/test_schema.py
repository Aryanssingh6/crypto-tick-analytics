from datetime import datetime, timezone

import pytest
from pydantic import ValidationError
from producer.schema import CryptoTick


@pytest.fixture
def valid_tick():
    now = datetime.now(timezone.utc)
    return {
        "trade_id": 1001,
        "symbol": "BTCUSDT",
        "price": 95000.50,
        "quantity": 0.25,
        "event_time": now,
        "ingestion_time": now,
        "is_buyer_maker": False,
        "source": "simulator"
    }


def test_valid_tick(valid_tick):
    tick = CryptoTick(**valid_tick)
    assert tick.symbol == "BTCUSDT"
    assert tick.price == 95000.50
    assert tick.quantity == 0.25


@pytest.mark.parametrize("symbol", [
    "BTCUSDT", "ETHUSDT", "SOLUSDT",
    "BNBUSDT", "XRPUSDT"
])
def test_supported_symbols(valid_tick, symbol):
    valid_tick["symbol"] = symbol
    assert CryptoTick(**valid_tick).symbol == symbol


@pytest.mark.parametrize("field,value", [
    ("price", -100),
    ("price", 0),
    ("price", float("nan")),
    ("price", float("inf")),
    ("quantity", -1),
    ("quantity", 0),
    ("quantity", float("inf")),
    ("trade_id", -1),
    ("symbol", "INVALID"),
    ("source", "unknown"),
    ("event_time", "invalid-date"),
    ("ingestion_time", "invalid-date"),
    ("is_buyer_maker", None),
])
def test_invalid_tick(valid_tick, field, value):
    valid_tick[field] = value
    with pytest.raises(ValidationError):
        CryptoTick(**valid_tick)


@pytest.mark.parametrize("field", [
    "trade_id", "symbol", "price", "quantity",
    "event_time", "ingestion_time",
    "source", "is_buyer_maker"
])
def test_missing_required_field(valid_tick, field):
    del valid_tick[field]
    with pytest.raises(ValidationError):
        CryptoTick(**valid_tick)


def test_json_serialization(valid_tick):
    tick = CryptoTick(**valid_tick)
    restored = CryptoTick.model_validate_json(
        tick.model_dump_json()
    )
    assert restored == tick


@pytest.mark.parametrize("source", ["simulator", "binance"])
def test_valid_sources(valid_tick, source):
    valid_tick["source"] = source
    assert CryptoTick(**valid_tick).source == source
