from collections import deque

from python.consumer_to_snowflake import event_to_row, flush_batch


def test_event_to_row_maps_fields():
    evt = {
        "event_id": "abc",
        "order_id": 1,
        "customer_id": 2,
        "new_status": "PAID",
        "status_ts": "2025-09-01T10:00:00+00:00",
    }
    row = event_to_row(evt)
    assert row["EVENT_ID"] == "abc"
    assert row["ORDER_ID"] == 1
    assert row["NEW_STATUS"] == "PAID"
    assert row["SOURCE"] == "order_service"


def test_flush_batch_empty_returns_zero():
    assert flush_batch(None, deque()) == 0
