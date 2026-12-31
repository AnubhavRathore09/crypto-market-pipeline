import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline" / "producer"))
from parse import parse


def test_parse_valid_match():
    msg = json.dumps({
        "type": "match",
        "product_id": "BTC-USD",
        "trade_id": 123456,
        "price": "95000.50",
        "size": "0.01",
        "side": "buy",
        "time": "2026-12-29T08:08:00.000000Z",
        "extra_field": "ignored",
    })
    assert parse(msg) == {
        "product_id": "BTC-USD",
        "trade_id": 123456,
        "price": "95000.50",
        "size": "0.01",
        "side": "buy",
        "time": "2026-12-29T08:08:00.000000Z",
    }


def test_parse_valid_last_match():
    msg = json.dumps({
        "type": "last_match",
        "product_id": "ETH-USD",
        "trade_id": 789,
        "price": "3400.00",
        "size": "0.5",
        "side": "sell",
        "time": "2026-12-29T08:08:01.000000Z",
    })
    result = parse(msg)
    assert result is not None
    assert result["product_id"] == "ETH-USD"


def test_parse_ignores_heartbeat():
    msg = json.dumps({"type": "heartbeat", "product_id": "BTC-USD"})
    assert parse(msg) is None


def test_parse_missing_required_field():
    msg = json.dumps({
        "type": "match",
        "product_id": "BTC-USD",
        "trade_id": 123456,
        "size": "0.01",
        "side": "buy",
        "time": "2026-12-29T08:08:00.000000Z",
    })
    assert parse(msg) is None
