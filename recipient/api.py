from datetime import datetime

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from recipient.models import TrackedShipment

router = APIRouter(tags=["Odbiorca"])


class HistoryItem(BaseModel):
    event_id: str
    event_type: str
    status: str
    description: str
    occurred_at: datetime


class TrackingView(BaseModel):
    shipment_number: str
    status: str
    failed_attempts: int
    recipient_name: str
    recipient_address: str
    updated_at: datetime
    history: list[HistoryItem]


@router.get("/shipments/{shipment_number}", response_model=TrackingView,
            summary="Bieżący status i historia przesyłki")
def track(shipment_number: str, request: Request):
    with request.app.state.session_factory() as session:
        shipment = session.get(TrackedShipment, shipment_number)
        if shipment is None:
            raise HTTPException(404, "Nie znaleziono przesyłki o podanym numerze")
        return TrackingView(
            shipment_number=shipment.shipment_number,
            status=shipment.status,
            failed_attempts=shipment.failed_attempts,
            recipient_name=shipment.recipient_name,
            recipient_address=shipment.recipient_address,
            updated_at=shipment.updated_at,
            history=[HistoryItem.model_validate(h, from_attributes=True) for h in shipment.history],
        )
