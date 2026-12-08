"""Kontrakt zdarzeń - jedyny "interfejs" między modułami.

Każda zmiana stanu przesyłki to osobne zdarzenie z unikalnym ``event_id``.
Zdarzenia trafiają do jednego tematu Kafki, a kluczem wiadomości jest numer
przesyłki, więc wszystkie zdarzenia jednej przesyłki lądują w tej samej
partycji i zachowują kolejność.
"""
from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from pydantic import BaseModel, ConfigDict, Field

MAX_DELIVERY_ATTEMPTS = 3


class EventType(StrEnum):
    SHIPMENT_REGISTERED = "ShipmentRegistered"
    SHIPMENT_PICKED_UP = "ShipmentPickedUp"
    DELIVERY_ATTEMPT_FAILED = "DeliveryAttemptFailed"
    SHIPMENT_DELIVERED = "ShipmentDelivered"
    SHIPMENT_RETURNED_TO_SENDER = "ShipmentReturnedToSender"


class ShipmentStatus(StrEnum):
    REGISTERED = "REGISTERED"                  # zarejestrowana, czeka na odbiór od nadawcy
    PICKED_UP = "PICKED_UP"                    # odebrana od nadawcy, w doręczeniu
    DELIVERY_FAILED = "DELIVERY_FAILED"        # była nieudana próba (mniej niż 3)
    DELIVERED = "DELIVERED"                    # doręczona
    RETURNED_TO_SENDER = "RETURNED_TO_SENDER"  # zwrócona po 3 nieudanych próbach


# Status, w jakim jest przesyłka po danym zdarzeniu.
STATUS_AFTER: dict[EventType, ShipmentStatus] = {
    EventType.SHIPMENT_REGISTERED: ShipmentStatus.REGISTERED,
    EventType.SHIPMENT_PICKED_UP: ShipmentStatus.PICKED_UP,
    EventType.DELIVERY_ATTEMPT_FAILED: ShipmentStatus.DELIVERY_FAILED,
    EventType.SHIPMENT_DELIVERED: ShipmentStatus.DELIVERED,
    EventType.SHIPMENT_RETURNED_TO_SENDER: ShipmentStatus.RETURNED_TO_SENDER,
}

FINAL_STATUSES = {ShipmentStatus.DELIVERED, ShipmentStatus.RETURNED_TO_SENDER}


class ShipmentEvent(BaseModel):
    """Koperta zdarzenia publikowana w Kafce (JSON)."""

    model_config = ConfigDict(frozen=True)

    event_id: UUID = Field(default_factory=uuid4)
    event_type: EventType
    shipment_number: str
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    source: str
    payload: dict[str, Any] = Field(default_factory=dict)

    def to_bytes(self) -> bytes:
        return self.model_dump_json().encode("utf-8")

    @classmethod
    def from_bytes(cls, raw: bytes) -> ShipmentEvent:
        return cls.model_validate_json(raw)


# --- fabryki zdarzeń (żeby moduły nie budowały payloadów "ręcznie") ---

def shipment_registered(number: str, sender: dict, recipient: dict, description: str | None) -> ShipmentEvent:
    return ShipmentEvent(
        event_type=EventType.SHIPMENT_REGISTERED,
        shipment_number=number,
        source="sender",
        payload={"sender": sender, "recipient": recipient, "description": description},
    )


def shipment_picked_up(number: str, courier_id: str) -> ShipmentEvent:
    return ShipmentEvent(
        event_type=EventType.SHIPMENT_PICKED_UP,
        shipment_number=number,
        source="courier",
        payload={"courier_id": courier_id},
    )


def delivery_attempt_failed(number: str, courier_id: str, reason: str) -> ShipmentEvent:
    return ShipmentEvent(
        event_type=EventType.DELIVERY_ATTEMPT_FAILED,
        shipment_number=number,
        source="courier",
        payload={"courier_id": courier_id, "reason": reason},
    )


def shipment_delivered(number: str, courier_id: str) -> ShipmentEvent:
    return ShipmentEvent(
        event_type=EventType.SHIPMENT_DELIVERED,
        shipment_number=number,
        source="courier",
        payload={"courier_id": courier_id},
    )


def shipment_returned_to_sender(number: str, failed_attempts: int) -> ShipmentEvent:
    # Identyfikator deterministyczny: jeśli zdarzenie, które wywołało zwrot,
    # zostanie przetworzone ponownie (np. po awarii przed commitem), powstanie
    # zdarzenie o TYM SAMYM event_id, a konsumenci je odrzucą jako duplikat.
    return ShipmentEvent(
        event_id=uuid5(NAMESPACE_URL, f"shipment/{number}/returned-to-sender"),
        event_type=EventType.SHIPMENT_RETURNED_TO_SENDER,
        shipment_number=number,
        source="courier",
        payload={"failed_attempts": failed_attempts},
    )
