from dataclasses import dataclass

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from courier.main import create_app as create_courier
from courier.models import Base as CourierBase
from recipient.main import create_app as create_recipient
from recipient.models import Base as RecipientBase
from sender.main import create_app as create_sender
from sender.models import Base as SenderBase
from shared.messaging import InMemoryEventBus


def sqlite_session_factory(metadata) -> sessionmaker:
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    metadata.create_all(engine)
    return sessionmaker(engine, expire_on_commit=False)


@dataclass
class System:
    bus: InMemoryEventBus
    sender: TestClient
    courier: TestClient
    recipient: TestClient

    def register(self, recipient_name: str = "Anna Nowak") -> str:
        r = self.sender.post("/shipments", json={
            "sender": {"name": "Sklep", "address": "ul. Długa 1, Warszawa"},
            "recipient": {"name": recipient_name, "address": "ul. Polna 2, Kraków", "phone": "600100200"},
            "description": "Paczka testowa",
        })
        assert r.status_code == 202
        return r.json()["shipment_number"]

    def pickup(self, number: str):
        return self.courier.post(f"/shipments/{number}/pickup", json={"courier_id": "k1"})

    def deliver(self, number: str):
        return self.courier.post(f"/shipments/{number}/delivery", json={"courier_id": "k1"})

    def fail(self, number: str, reason: str = "Brak odbiorcy"):
        return self.courier.post(f"/shipments/{number}/failed-attempts", json={"courier_id": "k1", "reason": reason})

    def track(self, number: str) -> dict:
        r = self.recipient.get(f"/shipments/{number}")
        assert r.status_code == 200
        return r.json()


@pytest.fixture
def system() -> System:
    bus = InMemoryEventBus()
    apps = [
        create_sender(sqlite_session_factory(SenderBase.metadata), bus),
        create_courier(sqlite_session_factory(CourierBase.metadata), bus),
        create_recipient(sqlite_session_factory(RecipientBase.metadata), bus),
    ]
    for app in apps:
        bus.subscribe(app.state.projection.handle)
    return System(bus, *(TestClient(app) for app in apps))
