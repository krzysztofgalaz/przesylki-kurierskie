from sqlalchemy import select

from courier.domain import CourierAction, ShipmentNotFound, ensure_allowed
from courier.models import CourierShipment
from shared.db import SessionFactory
from shared.events import (
    MAX_DELIVERY_ATTEMPTS,
    ShipmentEvent,
    ShipmentStatus,
    delivery_attempt_failed,
    shipment_delivered,
    shipment_picked_up,
)
from shared.messaging import EventPublisher


class CourierService:
    def __init__(self, session_factory: SessionFactory, publisher: EventPublisher):
        self._session_factory = session_factory
        self._publisher = publisher

    # --- zapytania ---

    def to_pick_up(self) -> list[CourierShipment]:
        return self._find(CourierShipment.status == ShipmentStatus.REGISTERED)

    def to_deliver(self) -> list[CourierShipment]:
        return self._find(
            CourierShipment.status.in_([ShipmentStatus.PICKED_UP, ShipmentStatus.DELIVERY_FAILED]),
            CourierShipment.failed_attempts < MAX_DELIVERY_ATTEMPTS,
        )

    def get(self, shipment_number: str) -> CourierShipment:
        with self._session_factory() as session:
            shipment = session.get(CourierShipment, shipment_number)
            if shipment is None:
                raise ShipmentNotFound(shipment_number)
            return shipment

    # --- polecenia ---

    def confirm_pickup(self, shipment_number: str, courier_id: str) -> ShipmentEvent:
        self._check(shipment_number, CourierAction.PICK_UP)
        return self._publish(shipment_picked_up(shipment_number, courier_id))

    def confirm_delivery(self, shipment_number: str, courier_id: str) -> ShipmentEvent:
        self._check(shipment_number, CourierAction.DELIVER)
        return self._publish(shipment_delivered(shipment_number, courier_id))

    def report_failed_attempt(self, shipment_number: str, courier_id: str, reason: str) -> ShipmentEvent:
        self._check(shipment_number, CourierAction.FAIL_ATTEMPT)
        return self._publish(delivery_attempt_failed(shipment_number, courier_id, reason))

    # --- pomocnicze ---

    def _check(self, shipment_number: str, action: CourierAction) -> None:
        shipment = self.get(shipment_number)
        ensure_allowed(action, shipment.status, shipment_number)

    def _publish(self, event: ShipmentEvent) -> ShipmentEvent:
        self._publisher.publish(event)
        return event

    def _find(self, *conditions) -> list[CourierShipment]:
        with self._session_factory() as session:
            query = select(CourierShipment).where(*conditions).order_by(CourierShipment.updated_at)
            return list(session.scalars(query))
