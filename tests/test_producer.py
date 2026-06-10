from python.producer_order_status import make_event, stream_from_dataframe


class FakeProducer:
    def __init__(self):
        self.messages = []

    def send(self, topic, value):
        self.messages.append((topic, value))

    def flush(self):
        pass


def test_make_event_structure():
    evt = make_event(1, 42, "CREATED")
    assert evt["order_id"] == 1
    assert evt["customer_id"] == 42
    assert evt["new_status"] == "CREATED"
    assert "event_id" in evt
    assert "status_ts" in evt


def test_stream_from_dataframe_publishes_events(sample_orders_df):
    producer = FakeProducer()
    count = stream_from_dataframe(sample_orders_df.head(2), producer, topic="test_topic", delay=0)
    assert count > 0
    assert len(producer.messages) == count
    assert producer.messages[0][1]["new_status"] == "CREATED"
