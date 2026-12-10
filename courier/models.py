"""Model odczytu modułu kuriera (baza courier_db)."""
from datetime import UTC, datetime

from sqlalchemy import DateTime, Integer, String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class CourierShipment(Base):

    __tablename__ = "courier_shipments"

    shipment_number: Mapped[str] = mapped_column(String(32), primary_key=True)
    status: Mapped[str] = mapped_column(String(32), index=True)
    failed_attempts: Mapped[int] = mapped_column(Integer, default=0)
    pickup_name: Mapped[str] = mapped_column(String(200))
    pickup_address: Mapped[str] = mapped_column(String(300))
    delivery_name: Mapped[str] = mapped_column(String(200))
    delivery_address: Mapped[str] = mapped_column(String(300))
    delivery_phone: Mapped[str | None] = mapped_column(String(40))
    courier_id: Mapped[str | None] = mapped_column(String(64))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ProcessedEvent(Base):
    __tablename__ = "processed_events"

    event_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    event_type: Mapped[str] = mapped_column(String(64))
    processed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(UTC))
