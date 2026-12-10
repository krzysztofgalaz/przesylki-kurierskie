"""REST API modułu kuriera."""
from datetime import datetime
from uuid import UUID

from fastapi import APIRouter, HTTPException, Request, status
from pydantic import BaseModel, Field

from courier.domain import InvalidTransition, ShipmentNotFound
from courier.models import CourierShipment
from courier.service import CourierService

router = APIRouter(tags=["Kurier"])


class CourierCommand(BaseModel):
    courier_id: str = Field(min_length=1, examples=["kurier-01"])


class FailedAttemptCommand(CourierCommand):
    reason: str = Field(min_length=1, examples=["Brak odbiorcy pod adresem"])


class CommandAccepted(BaseModel):
    shipment_number: str
    event_id: UUID
    event_type: str
    message: str


class CourierShipmentView(BaseModel):
    shipment_number: str
    status: str
    failed_attempts: int
    pickup_name: str
    pickup_address: str
    delivery_name: str
    delivery_address: str
    delivery_phone: str | None
    courier_id: str | None
    updated_at: datetime


def _service(request: Request) -> CourierService:
    return CourierService(request.app.state.session_factory, request.app.state.publisher)


def _view(s: CourierShipment) -> CourierShipmentView:
    return CourierShipmentView.model_validate(s, from_attributes=True)


def _run(command):
    try:
        event = command()
    except ShipmentNotFound as e:
        raise HTTPException(404, f"Nie znaleziono przesyłki {e}")
    except InvalidTransition as e:
        raise HTTPException(409, str(e))
    return CommandAccepted(
        shipment_number=event.shipment_number,
        event_id=event.event_id,
        event_type=event.event_type,
        message="Zdarzenie opublikowane w Kafce",
    )


@router.get("/pickups", response_model=list[CourierShipmentView], summary="Przesyłki do odebrania od nadawców")
def list_pickups(request: Request):
    return [_view(s) for s in _service(request).to_pick_up()]


@router.get("/deliveries", response_model=list[CourierShipmentView], summary="Przesyłki do doręczenia")
def list_deliveries(request: Request):
    return [_view(s) for s in _service(request).to_deliver()]


@router.get("/shipments/{shipment_number}", response_model=CourierShipmentView, summary="Szczegóły przesyłki")
def get_shipment(shipment_number: str, request: Request):
    try:
        return _view(_service(request).get(shipment_number))
    except ShipmentNotFound:
        raise HTTPException(404, f"Nie znaleziono przesyłki {shipment_number}")


@router.post("/shipments/{shipment_number}/pickup", status_code=status.HTTP_202_ACCEPTED,
             response_model=CommandAccepted, summary="Potwierdź odbiór przesyłki od nadawcy")
def confirm_pickup(shipment_number: str, body: CourierCommand, request: Request):
    return _run(lambda: _service(request).confirm_pickup(shipment_number, body.courier_id))


@router.post("/shipments/{shipment_number}/delivery", status_code=status.HTTP_202_ACCEPTED,
             response_model=CommandAccepted, summary="Potwierdź doręczenie")
def confirm_delivery(shipment_number: str, body: CourierCommand, request: Request):
    return _run(lambda: _service(request).confirm_delivery(shipment_number, body.courier_id))


@router.post("/shipments/{shipment_number}/failed-attempts", status_code=status.HTTP_202_ACCEPTED,
             response_model=CommandAccepted, summary="Zgłoś nieudaną próbę doręczenia")
def report_failed_attempt(shipment_number: str, body: FailedAttemptCommand, request: Request):
    return _run(lambda: _service(request).report_failed_attempt(shipment_number, body.courier_id, body.reason))
