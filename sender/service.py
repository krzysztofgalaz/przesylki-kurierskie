import secrets
from datetime import datetime

from shared.events import shipment_registered
from shared.messaging import EventPublisher


def generate_shipment_number() -> str:
    """Numer nadawany w chwili rejestracji, np. KP261204-48213907."""
    return f"KP{datetime.now():%y%m%d}-{secrets.randbelow(10**8):08d}"


class ShipmentRegistrationService:
    def __init__(self, publisher: EventPublisher):
        self._publisher = publisher

    def register(self, sender: dict, recipient: dict, description: str | None) -> str:
        """Rejestruje przesyłkę: nadaje numer i publikuje zdarzenie ShipmentRegistered."""
        number = generate_shipment_number()
        self._publisher.publish(shipment_registered(number, sender, recipient, description))
        return number
