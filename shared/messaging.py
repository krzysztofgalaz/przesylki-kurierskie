from __future__ import annotations

import logging
import threading
import time
from collections import deque
from collections.abc import Callable
from typing import Protocol

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import NoBrokersAvailable, TopicAlreadyExistsError
from kafka.structs import OffsetAndMetadata, TopicPartition

from shared.events import ShipmentEvent

log = logging.getLogger(__name__)

EventHandler = Callable[[ShipmentEvent], None]


class EventPublisher(Protocol):
    def publish(self, event: ShipmentEvent) -> None: ...


# -------------------- Kafka

def _retry_until_kafka_ready(factory, what: str, attempts: int = 30):
    for i in range(1, attempts + 1):
        try:
            return factory()
        except NoBrokersAvailable:
            log.warning("Kafka niedostępna (%s), próba %d/%d...", what, i, attempts)
            time.sleep(2)
    raise RuntimeError(f"Nie udało się połączyć z Kafką ({what})")


def ensure_topic(bootstrap_servers: str, topic: str, partitions: int) -> None:
    admin = _retry_until_kafka_ready(
        lambda: KafkaAdminClient(bootstrap_servers=bootstrap_servers, client_id="topic-init"),
        "admin",
    )
    try:
        admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
        log.info("Utworzono temat %s (%d partycje)", topic, partitions)
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


class KafkaEventPublisher:

    def __init__(self, bootstrap_servers: str, topic: str, producer: KafkaProducer | None = None):
        self._topic = topic
        self._producer = producer or _retry_until_kafka_ready(
            lambda: KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                acks="all",
                enable_idempotence=True,
                retries=5,
            ),
            "producer",
        )

    def publish(self, event: ShipmentEvent) -> None:
        future = self._producer.send(
            self._topic,
            key=event.shipment_number.encode("utf-8"),
            value=event.to_bytes(),
        )
        future.get(timeout=10)
        log.info("Opublikowano %s %s (%s)", event.event_type, event.shipment_number, event.event_id)

    def close(self) -> None:
        self._producer.close()


class KafkaEventConsumer:

    def __init__(self, bootstrap_servers: str, topic: str, group_id: str, handler: EventHandler):
        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._group_id = group_id
        self._handler = handler
        self._stop_requested = threading.Event()
        self._thread = threading.Thread(target=self._run, name=f"consumer-{group_id}", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop_requested.set()

    def join(self, timeout: float | None = None) -> None:
        self._thread.join(timeout)

    def _run(self) -> None:
        consumer = _retry_until_kafka_ready(
            lambda: KafkaConsumer(
                self._topic,
                bootstrap_servers=self._bootstrap_servers,
                group_id=self._group_id,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            ),
            f"consumer {self._group_id}",
        )
        log.info("Konsument %s nasłuchuje na %s", self._group_id, self._topic)
        try:
            while not self._stop_requested.is_set():
                batch = consumer.poll(timeout_ms=500)
                for tp, messages in batch.items():
                    self._process_partition(consumer, tp, messages)
        finally:
            consumer.close()

    def _process_partition(self, consumer: KafkaConsumer, tp: TopicPartition, messages) -> None:
        for msg in messages:
            try:
                event = ShipmentEvent.from_bytes(msg.value)
                self._handler(event)
            except Exception:
                log.exception("Błąd obsługi wiadomości %s@%d - ponowię", tp, msg.offset)
                consumer.seek(tp, msg.offset)
                time.sleep(2)
                return
            consumer.commit({tp: OffsetAndMetadata(msg.offset + 1, None, -1)})



class InMemoryEventBus:

    def __init__(self) -> None:
        self.published: list[ShipmentEvent] = []
        self._handlers: list[EventHandler] = []
        self._queue: deque[ShipmentEvent] = deque()
        self._dispatching = False

    def subscribe(self, handler: EventHandler) -> None:
        self._handlers.append(handler)

    def publish(self, event: ShipmentEvent) -> None:
        self.published.append(event)
        self.deliver(event)

    def deliver(self, event: ShipmentEvent) -> None:
        self._queue.append(event)
        if self._dispatching:
            return
        self._dispatching = True
        try:
            while self._queue:
                current = self._queue.popleft()
                for handler in self._handlers:
                    handler(current)
        finally:
            self._dispatching = False
