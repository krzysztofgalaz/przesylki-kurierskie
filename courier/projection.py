"""Aktualizacja modelu odczytu kuriera + decyzja o zwrocie do nadawcy."""
import logging

from sqlalchemy.orm import Session

from courier.domain import should_return_to_sender
from courier.models import CourierShipment, ProcessedEvent
from shared.db import SessionFactory, handle_once
from shared.events import (
    FINAL_STATUSES,
    EventType,
    ShipmentEvent,
    ShipmentStatus,
    shipment_returned_to_sender,
)
from shared.messaging import EventPublisher

log = logging.getLogger(__name__)


class CourierProjection:
    def __init__(self, session_factory: SessionFactory, publisher: EventPublisher):
        self._session_factory = session_factory
        self._publisher = publisher

    def handle(self, event: ShipmentEvent) -> None:
        handle_once(self._session_factory, ProcessedEvent, event, self._apply)

    def _apply(self, session: Session, event: ShipmentEvent) -> None:
        if event.event_type == EventType.SHIPMENT_REGISTERED:
            sender, recipient = event.payload["sender"], event.payload["recipient"]
            session.add(CourierShipment(
                shipment_number=event.shipment_number,
                status=ShipmentStatus.REGISTERED,
                failed_attempts=0,
                pickup_name=sender["name"],
                pickup_address=sender["address"],
                delivery_name=recipient["name"],
                delivery_address=recipient["address"],
                delivery_phone=recipient.get("phone"),
                updated_at=event.occurred_at,
            ))
            return

        shipment = session.get(CourierShipment, event.shipment_number)
        if shipment is None:
            log.warning("Zdarzenie %s dla nieznanej przesyłki %s", event.event_type, event.shipment_number)
            return
        if shipment.status in FINAL_STATUSES:
            return

        shipment.updated_at = event.occurred_at
        match event.event_type:
            case EventType.SHIPMENT_PICKED_UP:
                shipment.status = ShipmentStatus.PICKED_UP
                shipment.courier_id = event.payload.get("courier_id")
            case EventType.SHIPMENT_DELIVERED:
                shipment.status = ShipmentStatus.DELIVERED
            case EventType.DELIVERY_ATTEMPT_FAILED:
                shipment.failed_attempts += 1
                shipment.status = ShipmentStatus.DELIVERY_FAILED
                if should_return_to_sender(shipment.failed_attempts):
                    shipment.status = ShipmentStatus.RETURNED_TO_SENDER
                    self._publisher.publish(
                        shipment_returned_to_sender(shipment.shipment_number, shipment.failed_attempts)
                    )
            case EventType.SHIPMENT_RETURNED_TO_SENDER:
                shipment.status = ShipmentStatus.RETURNED_TO_SENDER
