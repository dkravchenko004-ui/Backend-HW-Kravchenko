import os
from pathlib import Path

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MODERATION_TOPIC = os.getenv("MODERATION_TOPIC", "moderation.requests")
MODERATION_DLQ_TOPIC = os.getenv("MODERATION_DLQ_TOPIC", "moderation.requests.dlq")
MODERATION_CONSUMER_GROUP = os.getenv("MODERATION_CONSUMER_GROUP", "moderation-worker")

# Все фоновые задачи пишут свои результаты сюда.
LOGS_DIR = Path(os.getenv("LOGS_DIR", Path(__file__).with_name("logs")))
