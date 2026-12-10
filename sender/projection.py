"""Aktualizacja modelu odczytu nadawcy na podstawie zdarzeń z Kafki."""
import logging

from sqlalchemy.orm import Session

from sender.models import ProcessedEvent, SenderShipment
from shared.db import SessionFactory, handle_once
from shared.events import FINAL_STATUSES, STATUS_AFTER, EventType, ShipmentEvent

log = logging.getLogger(__name__)


class SenderProjection:
    def __init__(self, session_factory: SessionFactory):
        self._session_factory = session_factory

    def handle(self, event: ShipmentEvent) -> None:
        handle_once(self._session_factory, ProcessedEvent, event, self._apply)

    @staticmethod
    def _apply(session: Session, event: ShipmentEvent) -> None:
        if event.event_type == EventType.SHIPMENT_REGISTERED:
            sender, recipient = event.payload["sender"], event.payload["recipient"]
            session.add(SenderShipment(
                shipment_number=event.shipment_number,
                sender_name=sender["name"],
                sender_address=sender["address"],
                sender_phone=sender.get("phone"),
                recipient_name=recipient["name"],
                recipient_address=recipient["address"],
                recipient_phone=recipient.get("phone"),
                description=event.payload.get("description"),
                status=STATUS_AFTER[event.event_type],
                failed_attempts=0,
                registered_at=event.occurred_at,
                updated_at=event.occurred_at,
            ))
            return

        shipment = session.get(SenderShipment, event.shipment_number)
        if shipment is None:
            log.warning("Zdarzenie %s dla nieznanej przesyłki %s", event.event_type, event.shipment_number)
            return
        if shipment.status in FINAL_STATUSES:
            log.warning("Przesyłka %s jest już zamknięta (%s) - ignoruję %s",
                        shipment.shipment_number, shipment.status, event.event_type)
            return
        if event.event_type == EventType.DELIVERY_ATTEMPT_FAILED:
            shipment.failed_attempts += 1
        shipment.status = STATUS_AFTER[event.event_type]
        shipment.updated_at = event.occurred_at
