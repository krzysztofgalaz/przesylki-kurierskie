"""Pomocnicze funkcje bazodanowe i mechanizm idempotentnego konsumenta."""
from __future__ import annotations

import logging
from collections.abc import Callable

from sqlalchemy import create_engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from shared.events import ShipmentEvent

log = logging.getLogger(__name__)

SessionFactory = Callable[[], Session]


def make_session_factory(url: str, metadata) -> sessionmaker:
    engine = create_engine(url, pool_pre_ping=True)
    metadata.create_all(engine)
    return sessionmaker(engine, expire_on_commit=False)


def handle_once(
    session_factory: SessionFactory,
    processed_model,
    event: ShipmentEvent,
    apply: Callable[[Session, ShipmentEvent], None],
) -> bool:
    """Wykonuje ``apply`` dokładnie raz dla danego ``event_id``.

    Zmiana modelu odczytu i wpis do tabeli ``processed_events`` są zapisywane
    w JEDNEJ transakcji - albo oba, albo żaden. Jeśli Kafka dostarczy to samo
    zdarzenie ponownie, wpis już istnieje i zdarzenie jest pomijane.
    Zwraca True, gdy zdarzenie zostało przetworzone, False dla duplikatu.
    """
    event_id = str(event.event_id)
    with session_factory() as session:
        if session.get(processed_model, event_id) is not None:
            log.info("Pomijam duplikat zdarzenia %s (%s)", event_id, event.event_type)
            return False
        apply(session, event)
        session.add(processed_model(event_id=event_id, event_type=str(event.event_type)))
        try:
            session.commit()
        except IntegrityError:
            # Ten sam event_id przetworzony równolegle - traktujemy jak duplikat.
            session.rollback()
            return False
    return True
