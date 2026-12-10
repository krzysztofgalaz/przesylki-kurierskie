from enum import StrEnum

from shared.events import MAX_DELIVERY_ATTEMPTS, ShipmentStatus


class CourierAction(StrEnum):
    PICK_UP = "odbiór od nadawcy"
    DELIVER = "doręczenie"
    FAIL_ATTEMPT = "nieudana próba doręczenia"


ALLOWED_FROM: dict[CourierAction, set[ShipmentStatus]] = {
    CourierAction.PICK_UP: {ShipmentStatus.REGISTERED},
    CourierAction.DELIVER: {ShipmentStatus.PICKED_UP, ShipmentStatus.DELIVERY_FAILED},
    CourierAction.FAIL_ATTEMPT: {ShipmentStatus.PICKED_UP, ShipmentStatus.DELIVERY_FAILED},
}


class ShipmentNotFound(Exception):
    pass


class InvalidTransition(Exception):
    pass


def ensure_allowed(action: CourierAction, status: str, shipment_number: str) -> None:
    if ShipmentStatus(status) not in ALLOWED_FROM[action]:
        raise InvalidTransition(
            f"Nie można wykonać czynności '{action}' dla przesyłki {shipment_number} w statusie {status}"
        )


def should_return_to_sender(failed_attempts: int) -> bool:
    return failed_attempts >= MAX_DELIVERY_ATTEMPTS
