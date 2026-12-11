from shared.events import EventType, shipment_returned_to_sender


def _events(system, number, event_type):
    return [e for e in system.bus.published if e.shipment_number == number and e.event_type == event_type]


def test_duplicate_event_does_not_duplicate_history(system):
    number = system.register()
    system.pickup(number)
    before = system.track(number)

    for event in [e for e in system.bus.published if e.shipment_number == number]:
        system.bus.deliver(event)

    after = system.track(number)
    assert after["history"] == before["history"]
    assert len(after["history"]) == 2


def test_duplicate_failed_attempt_is_not_counted_twice(system):
    number = system.register()
    system.pickup(number)
    system.fail(number)
    system.fail(number)
    second_failure = _events(system, number, EventType.DELIVERY_ATTEMPT_FAILED)[-1]

    system.bus.deliver(second_failure)
    system.bus.deliver(second_failure)

    assert system.track(number)["failed_attempts"] == 2
    assert system.courier.get(f"/shipments/{number}").json()["failed_attempts"] == 2
    assert system.sender.get(f"/shipments/{number}").json()["failed_attempts"] == 2
    assert system.track(number)["status"] == "DELIVERY_FAILED"
    assert _events(system, number, EventType.SHIPMENT_RETURNED_TO_SENDER) == []


def test_distinct_failed_attempts_are_counted(system):
    number = system.register()
    system.pickup(number)
    for _ in range(3):
        system.fail(number)
    assert system.track(number)["failed_attempts"] == 3


def test_return_event_has_deterministic_id():
    assert shipment_returned_to_sender("KP1", 3).event_id == shipment_returned_to_sender("KP1", 3).event_id
    assert shipment_returned_to_sender("KP1", 3).event_id != shipment_returned_to_sender("KP2", 3).event_id
