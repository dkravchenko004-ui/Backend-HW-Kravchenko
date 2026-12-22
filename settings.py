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

# По умолчанию те же границы, что в ДЗ5: поведение сервиса не меняется.
MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))
# Сколько синхронных вызовов модели можно выполнять одновременно.
MODEL_MAX_CONCURRENCY = int(os.getenv("MODEL_MAX_CONCURRENCY", "100"))
# Сколько ждать свободный слот модели, прежде чем ответить 503.
MODEL_QUEUE_TIMEOUT_S = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))

RELAY_METRICS_PORT = int(os.getenv("RELAY_METRICS_PORT", "8002"))
WORKER_METRICS_PORT = int(os.getenv("WORKER_METRICS_PORT", "8001"))
PG_POOL_MAX = int(os.getenv("PG_POOL_MAX", "10"))
PG_POOL_ACQUIRE_TIMEOUT_S = float(os.getenv("PG_POOL_ACQUIRE_TIMEOUT_S", "1"))
REDIS_SOCKET_TIMEOUT_S = float(os.getenv("REDIS_SOCKET_TIMEOUT_S", "0.15"))
