import sys

from kafka import KafkaConsumer, KafkaProducer

from shared import config
from shared.events import EventType, ShipmentEvent

def main() -> None:
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(1)
    number = sys.argv[1]
    event_type = EventType(sys.argv[2]) if len(sys.argv) > 2 else EventType.DELIVERY_ATTEMPT_FAILED

    consumer = KafkaConsumer(
        config.KAFKA_TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=None,
        auto_offset_reset="earliest",
        consumer_timeout_ms=3000,
    )
    originals = []
    for msg in consumer:
        event = ShipmentEvent.from_bytes(msg.value)
        if event.shipment_number == number and event.event_type == event_type:
            originals.append(msg)
    consumer.close()

    if not originals:
        print(f"Brak zdarzeń {event_type} dla przesyłki {number}")
        return

    producer = KafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS)
    for msg in originals:
        producer.send(config.KAFKA_TOPIC, key=msg.key, value=msg.value).get(timeout=10)
        event = ShipmentEvent.from_bytes(msg.value)
        print(f"Ponownie wysłano {event.event_type} event_id={event.event_id}")
    producer.close()


if __name__ == "__main__":
    main()
