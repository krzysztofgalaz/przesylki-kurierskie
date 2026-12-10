"""Budowanie bieżącego statusu i historii przesyłki ze zdarzeń."""
import logging

from sqlalchemy.orm import Session

from recipient.models import HistoryEntry, ProcessedEvent, TrackedShipment
from shared.db import SessionFactory, handle_once
from shared.events import FINAL_STATUSES, STATUS_AFTER, EventType, ShipmentEvent

log = logging.getLogger(__name__)


def describe(event: ShipmentEvent, failed_attempts: int) -> str:
    p = event.payload
    match event.event_type:
        case EventType.SHIPMENT_REGISTERED:
            return f"Przesyłka zarejestrowana przez nadawcę ({p['sender']['name']})"
        case EventType.SHIPMENT_PICKED_UP:
            return f"Kurier {p.get('courier_id')} odebrał przesyłkę od nadawcy"
        case EventType.DELIVERY_ATTEMPT_FAILED:
            return f"Nieudana próba doręczenia nr {failed_attempts}: {p.get('reason')}"
        case EventType.SHIPMENT_DELIVERED:
            return "Przesyłka doręczona"
        case EventType.SHIPMENT_RETURNED_TO_SENDER:
            return f"Przesyłka zwrócona do nadawcy po {p.get('failed_attempts')} nieudanych próbach doręczenia"
    return str(event.event_type)


class RecipientProjection:
    def __init__(self, session_factory: SessionFactory):
        self._session_factory = session_factory

    def handle(self, event: ShipmentEvent) -> None:
        handle_once(self._session_factory, ProcessedEvent, event, self._apply)

    @staticmethod
    def _apply(session: Session, event: ShipmentEvent) -> None:
        status = STATUS_AFTER[event.event_type]

        if event.event_type == EventType.SHIPMENT_REGISTERED:
            recipient = event.payload["recipient"]
            shipment = TrackedShipment(
                shipment_number=event.shipment_number,
                status=status,
                failed_attempts=0,
                recipient_name=recipient["name"],
                recipient_address=recipient["address"],
                updated_at=event.occurred_at,
            )
            session.add(shipment)
        else:
            shipment = session.get(TrackedShipment, event.shipment_number)
            if shipment is None:
                log.warning("Zdarzenie %s dla nieznanej przesyłki %s", event.event_type, event.shipment_number)
                return
            if shipment.status in FINAL_STATUSES:
                log.warning("Przesyłka %s jest już zamknięta - ignoruję %s", event.shipment_number, event.event_type)
                return
            if event.event_type == EventType.DELIVERY_ATTEMPT_FAILED:
                shipment.failed_attempts += 1
            shipment.status = status
            shipment.updated_at = event.occurred_at

        session.add(HistoryEntry(
            event_id=str(event.event_id),
            shipment_number=event.shipment_number,
            event_type=str(event.event_type),
            status=status,
            description=describe(event, shipment.failed_attempts),
            occurred_at=event.occurred_at,
        ))
