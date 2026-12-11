from shared.events import ShipmentEvent, shipment_picked_up
from shared.messaging import KafkaEventPublisher


class FakeFuture:
    def get(self, timeout=None):
        return None


class FakeProducer:
    def __init__(self):
        self.sent = []

    def send(self, topic, key=None, value=None):
        self.sent.append((topic, key, value))
        return FakeFuture()

    def close(self):
        pass


def test_shipment_number_is_message_key():
    producer = FakeProducer()
    publisher = KafkaEventPublisher("unused:9092", "shipment-events", producer=producer)
    event = shipment_picked_up("KP261204-00000001", "k1")

    publisher.publish(event)

    topic, key, value = producer.sent[0]
    assert topic == "shipment-events"
    assert key == b"KP261204-00000001"
    assert ShipmentEvent.from_bytes(value) == event


def test_each_event_has_unique_id():
    a = shipment_picked_up("KP1", "k1")
    b = shipment_picked_up("KP1", "k1")
    assert a.event_id != b.event_id


class FakeMessage:
    def __init__(self, offset, event):
        self.offset = offset
        self.value = event.to_bytes()


class FakeConsumer:
    def __init__(self):
        self.commits, self.seeks = [], []

    def commit(self, offsets):
        self.commits.extend((tp, o.offset) for tp, o in offsets.items())

    def seek(self, tp, offset):
        self.seeks.append((tp, offset))


def test_consumer_commits_after_processing_and_retries_failed_message(monkeypatch):
    from kafka.structs import TopicPartition
    from shared import messaging
    monkeypatch.setattr(messaging.time, "sleep", lambda s: None)

    handled = []

    def handler(event):
        if event.payload["courier_id"] == "boom":
            raise RuntimeError("błąd bazy")
        handled.append(event)

    tp = TopicPartition("shipment-events", 0)
    msgs = [FakeMessage(10, shipment_picked_up("KP1", "k1")),
            FakeMessage(11, shipment_picked_up("KP2", "boom")),
            FakeMessage(12, shipment_picked_up("KP3", "k1"))]
    consumer = FakeConsumer()
    messaging.KafkaEventConsumer("x", "shipment-events", "g", handler)._process_partition(consumer, tp, msgs)

    assert len(handled) == 1
    assert consumer.commits == [(tp, 11)]
    assert consumer.seeks == [(tp, 11)]


def test_consumer_thread_starts_and_stops(monkeypatch):
    import threading
    from shared import messaging

    polled = threading.Event()

    class FakeKafkaConsumer:
        def __init__(self, *args, **kwargs):
            pass

        def poll(self, timeout_ms=0):
            polled.set()
            return {}

        def close(self):
            pass

    monkeypatch.setattr(messaging, "KafkaConsumer", FakeKafkaConsumer)
    consumer = messaging.KafkaEventConsumer("localhost:9092", "shipment-events", "g", lambda e: None)
    consumer.start()
    assert polled.wait(timeout=5)
    consumer.stop()
    consumer.join(timeout=5)
