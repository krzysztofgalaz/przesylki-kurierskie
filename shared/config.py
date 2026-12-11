import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "shipment-events")
KAFKA_PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "3"))

_DB_HOST = os.getenv("DB_HOST", "localhost")
_DB_PORT = os.getenv("DB_PORT", "5433")
_DB_USER = os.getenv("DB_USER", "kurier")
_DB_PASSWORD = os.getenv("DB_PASSWORD", "kurier")


def database_url(db_name: str) -> str:
    env_name = f"{db_name.upper()}_URL"
    return os.getenv(
        env_name,
        f"postgresql+psycopg://{_DB_USER}:{_DB_PASSWORD}@{_DB_HOST}:{_DB_PORT}/{db_name}",
    )
