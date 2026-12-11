from shared.events import EventType


def test_registration_assigns_number_and_is_visible_in_all_modules(system):
    number = system.register()

    assert number.startswith("KP")
    assert system.sender.get(f"/shipments/{number}").json()["status"] == "REGISTERED"
    assert [s["shipment_number"] for s in system.courier.get("/pickups").json()] == [number]
    assert system.track(number)["status"] == "REGISTERED"


def test_happy_path_pickup_and_delivery(system):
    number = system.register()

    assert system.pickup(number).status_code == 202
    assert system.courier.get("/pickups").json() == []
    assert [s["shipment_number"] for s in system.courier.get("/deliveries").json()] == [number]

    assert system.deliver(number).status_code == 202
    tracking = system.track(number)
    assert tracking["status"] == "DELIVERED"
    assert [h["event_type"] for h in tracking["history"]] == [
        "ShipmentRegistered", "ShipmentPickedUp", "ShipmentDelivered",
    ]
    assert system.courier.get("/deliveries").json() == []
    assert system.sender.get(f"/shipments/{number}").json()["status"] == "DELIVERED"


def test_delivery_after_one_failed_attempt(system):
    number = system.register()
    system.pickup(number)
    system.fail(number)
    assert system.track(number)["status"] == "DELIVERY_FAILED"

    system.deliver(number)
    tracking = system.track(number)
    assert tracking["status"] == "DELIVERED"
    assert tracking["failed_attempts"] == 1


def test_three_failed_attempts_return_shipment_to_sender(system):
    number = system.register()
    system.pickup(number)
    for reason in ["Brak odbiorcy", "Zamknięta brama", "Nie odbiera telefonu"]:
        assert system.fail(number, reason).status_code == 202

    tracking = system.track(number)
    assert tracking["status"] == "RETURNED_TO_SENDER"
    assert tracking["failed_attempts"] == 3
    assert tracking["history"][-1]["event_type"] == "ShipmentReturnedToSender"
    assert system.sender.get(f"/shipments/{number}").json()["status"] == "RETURNED_TO_SENDER"
    assert system.courier.get("/deliveries").json() == []

    returned_events = [e for e in system.bus.published if e.event_type == EventType.SHIPMENT_RETURNED_TO_SENDER]
    assert len(returned_events) == 1


def test_courier_cannot_skip_steps_or_change_closed_shipment(system):
    number = system.register()
    assert system.deliver(number).status_code == 409
    assert system.fail(number).status_code == 409

    system.pickup(number)
    assert system.pickup(number).status_code == 409
    system.deliver(number)
    assert system.deliver(number).status_code == 409
    assert system.fail(number).status_code == 409


def test_returned_shipment_cannot_be_delivered(system):
    number = system.register()
    system.pickup(number)
    for _ in range(3):
        system.fail(number)
    assert system.fail(number).status_code == 409
    assert system.deliver(number).status_code == 409


def test_unknown_shipment(system):
    assert system.recipient.get("/shipments/KP000000-00000000").status_code == 404
    assert system.pickup("KP000000-00000000").status_code == 404


def test_validation_of_input(system):
    r = system.sender.post("/shipments", json={"sender": {"name": "", "address": "x"}, "recipient": {}})
    assert r.status_code == 422
