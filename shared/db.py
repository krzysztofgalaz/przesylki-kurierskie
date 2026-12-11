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
            session.rollback()
            return False
    return True
