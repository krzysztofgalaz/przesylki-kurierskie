"""Uruchomienie modułu "na produkcji": baza, temat w Kafce, producent i wątek konsumenta."""
from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass

from sqlalchemy.orm import sessionmaker

from shared import config
from shared.db import make_session_factory
from shared.messaging import EventHandler, EventPublisher, KafkaEventConsumer, KafkaEventPublisher, ensure_topic


@dataclass
class ModuleRuntime:
    session_factory: sessionmaker
    publisher: KafkaEventPublisher
    consumer: KafkaEventConsumer

    def stop(self) -> None:
        self.consumer.stop()
        self.consumer.join(timeout=5)
        self.publisher.close()


def configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(threadName)s] %(name)s: %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)


def start_runtime(
    group_id: str,
    db_name: str,
    metadata,
    make_handler: Callable[[sessionmaker, EventPublisher], EventHandler],
) -> ModuleRuntime:
    configure_logging()
    session_factory = make_session_factory(config.database_url(db_name), metadata)
    ensure_topic(config.KAFKA_BOOTSTRAP_SERVERS, config.KAFKA_TOPIC, config.KAFKA_PARTITIONS)
    publisher = KafkaEventPublisher(config.KAFKA_BOOTSTRAP_SERVERS, config.KAFKA_TOPIC)
    consumer = KafkaEventConsumer(
        config.KAFKA_BOOTSTRAP_SERVERS,
        config.KAFKA_TOPIC,
        group_id=group_id,
        handler=make_handler(session_factory, publisher),
    )
    consumer.start()
    return ModuleRuntime(session_factory, publisher, consumer)
