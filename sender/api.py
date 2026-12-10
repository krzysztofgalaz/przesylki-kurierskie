"""REST API modułu nadawcy."""
from datetime import datetime

from fastapi import APIRouter, HTTPException, Request, status
from pydantic import BaseModel, Field
from sqlalchemy import select

from sender.models import SenderShipment
from sender.service import ShipmentRegistrationService

router = APIRouter(tags=["Nadawca"])


class Party(BaseModel):
    name: str = Field(min_length=1, examples=["Jan Kowalski"])
    address: str = Field(min_length=1, examples=["ul. Długa 5, 00-001 Warszawa"])
    phone: str | None = Field(default=None, examples=["+48 600 100 200"])


class RegisterShipmentRequest(BaseModel):
    sender: Party
    recipient: Party
    description: str | None = Field(default=None, examples=["Książki, 2 kg"])


class RegisterShipmentResponse(BaseModel):
    shipment_number: str
    status: str
    message: str


class ShipmentView(BaseModel):
    shipment_number: str
    status: str
    failed_attempts: int
    sender_name: str
    recipient_name: str
    recipient_address: str
    description: str | None
    registered_at: datetime
    updated_at: datetime


def _to_view(s: SenderShipment) -> ShipmentView:
    return ShipmentView(
        shipment_number=s.shipment_number, status=s.status, failed_attempts=s.failed_attempts,
        sender_name=s.sender_name, recipient_name=s.recipient_name, recipient_address=s.recipient_address,
        description=s.description, registered_at=s.registered_at, updated_at=s.updated_at,
    )


@router.post("/shipments", status_code=status.HTTP_202_ACCEPTED, response_model=RegisterShipmentResponse,
             summary="Zarejestruj nową przesyłkę (nadaje numer)")
def register_shipment(body: RegisterShipmentRequest, request: Request):
    service = ShipmentRegistrationService(request.app.state.publisher)
    number = service.register(body.sender.model_dump(), body.recipient.model_dump(), body.description)
    return RegisterShipmentResponse(
        shipment_number=number,
        status="REGISTERED",
        message="Przesyłka zarejestrowana - zdarzenie ShipmentRegistered opublikowane w Kafce.",
    )


@router.get("/shipments", response_model=list[ShipmentView], summary="Lista przesyłek nadawcy")
def list_shipments(request: Request, sender_name: str | None = None):
    with request.app.state.session_factory() as session:
        query = select(SenderShipment).order_by(SenderShipment.registered_at)
        if sender_name:
            query = query.where(SenderShipment.sender_name == sender_name)
        return [_to_view(s) for s in session.scalars(query)]


@router.get("/shipments/{shipment_number}", response_model=ShipmentView, summary="Status przesyłki nadawcy")
def get_shipment(shipment_number: str, request: Request):
    with request.app.state.session_factory() as session:
        shipment = session.get(SenderShipment, shipment_number)
        if shipment is None:
            raise HTTPException(404, "Nie znaleziono przesyłki (jeśli właśnie ją nadano, spróbuj za chwilę)")
        return _to_view(shipment)
