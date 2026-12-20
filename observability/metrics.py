"""Метрики Prometheus. API отдаёт их на GET /metrics, воркер и relay — на своих портах."""

from prometheus_client import Counter, Gauge, Histogram

import settings

# Кэш отвечает за миллисекунды, модель думает до 6 секунд, таймаут обрывает её на 3.
# Бакеты покрывают оба режима и оставляют запас выше таймаута, чтобы p99 не упирался в последний бакет.
HTTP_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 3, 4, 5, 6, 8, 10)
MODEL_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 3, 4, 5, 6, 8)
# От постановки задачи до результата входит ожидание в очереди, поэтому шкала длиннее.
E2E_BUCKETS = (0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120)

HTTP_REQUESTS = Counter(
    "http_requests_total",
    "HTTP-запросы API",
    ["method", "path", "status"],
)
# До первой ошибки Prometheus должен успеть снять нулевой отсчёт счётчика.
for status in ("200", "500", "503"):
    HTTP_REQUESTS.labels("POST", "/simple_predict", status)

HTTP_DURATION = Histogram(
    "http_request_duration_seconds",
    "Длительность HTTP-запроса",
    ["method", "path"],
    buckets=HTTP_BUCKETS,
)
HTTP_IN_FLIGHT = Gauge(
    "http_in_flight_requests",
    "Сколько HTTP-запросов обрабатывается сейчас",
)

MODEL_PREDICTIONS = Counter(
    "model_predictions_total",
    "Вызовы модели",
    ["result"],
)
MODEL_DURATION = Histogram(
    "model_prediction_duration_seconds",
    "Время работы модели",
    buckets=MODEL_BUCKETS,
)
CACHE_REQUESTS = Counter(
    "cache_requests_total",
    "Обращения к кэшу предсказаний",
    ["result"],
)

MODERATION_MESSAGES = Counter(
    "moderation_messages_total",
    "Сообщения воркера модерации",
    ["status"],
)
MODERATION_RETRIES = Counter(
    "moderation_retries_total",
    "Повторы после TemporaryModerationError",
)
MODERATION_DLQ = Counter(
    "moderation_dlq_total",
    "Сообщения, отправленные в DLQ",
)
MODERATION_E2E = Histogram(
    "moderation_task_e2e_seconds",
    "Время от created_at задачи до сохранения результата",
    buckets=E2E_BUCKETS,
)

OUTBOX_UNPUBLISHED = Gauge(
    "outbox_unpublished",
    "Неотправленные строки outbox",
)
OUTBOX_OLDEST_AGE = Gauge(
    "outbox_oldest_unpublished_age_seconds",
    "Возраст самой старой неотправленной строки outbox",
)
MODEL_IN_FLIGHT = Gauge(
    "model_in_flight",
    "Сколько синхронных вызовов модели выполняется сейчас",
)
MODEL_REJECTED = Counter(
    "model_rejected_total",
    "Синхронные вызовы модели, отклонённые из-за лимита одновременности",
)

PG_POOL_IN_USE = Gauge("pg_pool_in_use", "Занятые соединения PostgreSQL")
PG_POOL_LIMIT = Gauge("pg_pool_limit", "Максимальный размер пула PostgreSQL")
PG_POOL_LIMIT.set_function(lambda: settings.PG_POOL_MAX)
PG_POOL_TIMEOUTS = Counter("pg_pool_acquire_timeouts_total", "Таймауты получения соединения")
PG_POOL_ACQUIRE = Histogram(
    "pg_pool_acquire_seconds",
    "Ожидание соединения, включая попытки с таймаутом",
    # От свободного соединения до стандартного лимита 1 с и задержек под нагрузкой.
    buckets=(0.0001, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1, 1.5, 2, 5),
)
MODEL_LIMIT = Gauge("model_concurrency_limit", "Лимит одновременных вызовов модели")
MODEL_LIMIT.set_function(lambda: settings.MODEL_MAX_CONCURRENCY)
