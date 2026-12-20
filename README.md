# Сервис модерации объявлений

HTTP API на FastAPI. По данным объявления сервис решает, есть ли в нём нарушение.

Ответ `POST /predict` — одно булево значение:

- `true` — нарушение есть;
- `false` — нарушения нет.

## Правило

На этом этапе проверка наивная:

- подтверждённый продавец публикует объявление без нарушений;
- неподтверждённый продавец публикует без нарушений только если у объявления есть хотя бы одно изображение.

## ДЗ6. Наблюдаемость и устойчивость

- [Запуск API, relay, воркера и k6](#окружение-сервис-relay-и-воркер)
- [Пул PostgreSQL и проверки зависимостей](#пул-соединений)
- [Нагрузочное тестирование и график Grafana](#нагрузочное-тестирование)
- [SLO и расчёт бюджетов](SLO.md) и [проверка алерта](#slo-и-алерт)
- [Тесты](#тесты)

## Исправления по рецензии ДЗ5

1. [Интеграционный тест TTL](tests/test_close_item.py) `test_cached_result_gets_ttl_in_redis` записывает результат через репозиторий и проверяет командой Redis TTL, что осталось от 1 до 600 секунд.
2. [Юнит-тест инвалидации](tests/test_prediction_cache.py) `test_repository_forget_invalidates_cached_result` проверяет вызов удаления конкретного ключа при `forget(5)`. В этом же файле проверены попадание и заполнение кэша.
3. [ModerationResultStorage](repositories/moderation_result_storage.py) выполняет SQL. [PredictionCache](repositories/prediction_cache.py) работает с Redis. [ModerationResultRepository](repositories/moderation_results.py) управляет чтением, заполнением и инвалидацией кэша.

## Запрос

`POST /predict`

```json
{
  "seller_id": 1,
  "is_verified_seller": false,
  "item_id": 100,
  "name": "Велосипед",
  "description": "Почти новый",
  "category": 3,
  "images_qty": 0
}
```

Ответ: `true`.

Все поля обязательны. `seller_id` и `item_id` больше нуля, `name` не пустое, `images_qty` не меньше нуля. Неверный тип или пропущенное поле возвращает **400**. Ошибка при сохранении решения возвращает **500**.

## База данных

Продавцы и объявления хранятся в PostgreSQL. Таблицы `users` и `items` связаны через `items.seller_id → users.id`. При удалении продавца его объявления удаляются вместе с ним.

Посмотреть применённые миграции: `pgmigrate -d db info`.

## Кэш результатов

Сохранённый результат задачи читается из Redis, ключ `prediction:{task_id}`. Если ключа нет, сервис берёт строку из PostgreSQL и кладёт её в кэш на 10 минут. Когда воркер записывает результат или объявление закрывают через `POST /close?item_id=1`, ключ удаляется сразу, не дожидаясь TTL. Вместе с удалением меняется версия ключа: ответ, прочитанный из базы до инвалидации, в Redis уже не записывается. Если Redis недоступен, чтение идёт в БД.

Для синхронного результата используется ключ `simple_predict:{item_id}` с тем же TTL. Десять минут позволяют повторно использовать решение при частых чтениях и ограничивают срок жизни устаревшего значения при сбое инвалидации. Перед обращением к БД репозиторий запоминает версию ключа. После вычисления Lua-скрипт проверяет версию и записывает результат атомарно. Если во время вычисления прошёл `/close`, начатый запрос может вернуть результат клиенту, но при работающем Redis он уже не восстановит удалённый ключ.

## Предсказание по id объявления

`POST /simple_predict?item_id=1`

При промахе кэша сервис одним запросом с `JOIN` берёт объявление и продавца из БД и применяет то же правило, что и `/predict`. Ответ тоже `true` или `false`.

- **400** — `item_id` не передан, не целое число или не больше нуля;
- **404** — объявления нет в БД;
- **409** — объявление закрыто
- **500** — ошибка модели или обращения к БД
- **503** — превышено время ожидания модели, слота или соединения с БД

## Асинхронная модерация

Долгое предсказание не держит HTTP-запрос. Клиент ставит задачу и потом сам спрашивает результат.

1. `POST /async_predict` с телом `{"item_id": 1}` — сервис в одной транзакции пишет задачу в `moderation_results` (статус `pending`) и событие в таблицу `outbox`, сразу отвечает `{"task_id": ..., "status": "pending"}`. В Kafka обработчик не ходит.
2. Отдельный процесс `jobs.outbox_relay` забирает неотправленные строки из outbox и публикует их в топик `moderation.requests`.
3. Отдельный процесс `jobs.moderation_worker` читает топик, делает то же предсказание, что `/simple_predict`, и сохраняет результат.
4. `GET /moderation_result/{task_id}` возвращает `{task_id, status, is_violation, error_message}`.

Закрытое объявление повторно в очередь не ставится: `POST /async_predict` отвечает **409**. Создание задачи и закрытие блокируют одну и ту же строку, поэтому при одновременных запросах новая задача не остаётся.

`/predict` и `/simple_predict` по-прежнему отвечают `true` или `false`. Если модель не успела за `MODEL_TIMEOUT_S`, клиент получает **503**. Если свободного слота модели нет за `MODEL_QUEUE_TIMEOUT_S`, тоже **503** и заголовок `Retry-After`.

## Окружение, сервис, relay и воркер

Нужны Python 3.12 и запущенный Docker Desktop. Команды выполняются из корня проекта в PowerShell. Создайте окружение один раз и активируйте его в каждом новом терминале командой `.venv\Scripts\Activate.ps1`.

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker compose up -d --wait
docker compose exec -T redpanda rpk topic create moderation.requests -p 3
docker compose exec -T redpanda rpk topic create moderation.requests.dlq -p 1
pgmigrate -d db -t latest migrate
```

Топики достаточно создать один раз. Повторный `rpk topic create` не мешает: скрипт `docker/redpanda/create_topics.sh` делает то же самое.

Терминал 1 — HTTP API. Хост `0.0.0.0` нужен, чтобы Prometheus из Docker достучался до процесса на машине:

```powershell
fastapi dev --host 0.0.0.0
```

Терминал 2 — публикация outbox в Kafka:

```powershell
python -m jobs.outbox_relay
```

Терминал 3 — воркер модерации:

```powershell
python -m jobs.moderation_worker
```

Redpanda Console: `http://localhost:8080`. Документация API: `http://127.0.0.1:8000/docs`.
Prometheus: `http://localhost:9090`. Grafana: `http://localhost:3000`, дашборд «Модерация» появляется сам после `docker compose up -d`.

Prometheus опрашивает API на порту 8000, воркер на 8001 и relay на 8002 каждые 5 секунд. На [странице targets](http://localhost:9090/targets) должны быть три `UP`. [Дашборд Grafana](http://localhost:3000/d/moderation/moderacija) и источник данных подключены через provisioning.

| Переменная | По умолчанию | Назначение |
| --- | ---: | --- |
| `MODEL_DELAY_MIN_S` / `MODEL_DELAY_MAX_S` | 0.1 / 6 | Границы задержки в секундах |
| `MODEL_FAILURE_RATE` | 0 | Вероятность ModelError от 0 до 1 |
| `MODEL_TIMEOUT_S` | 3 | Таймаут модели в секундах. Воркер повторяет временную ошибку |
| `MODEL_MAX_CONCURRENCY` / `MODEL_QUEUE_TIMEOUT_S` | 100 / 0.05 | Число слотов модели и время ожидания слота |
| `PG_POOL_MAX` / `PG_POOL_ACQUIRE_TIMEOUT_S` | 10 / 1 | Лимит пула и время ожидания соединения |
| `REDIS_SOCKET_TIMEOUT_S` | 0.15 | Таймауты подключения и операций Redis в секундах |

Для нагрузки остановите обычный API в первом терминале и запустите один процесс с короткой задержкой. Команда ниже повторяет замеры без автоматической перезагрузки.

```powershell
$env:MODEL_DELAY_MIN_S="0.05"
$env:MODEL_DELAY_MAX_S="0.3"
$env:MODEL_FAILURE_RATE="0"
python -m uvicorn main:app --host 0.0.0.0 --port 8000 --no-access-log
```

В четвёртом терминале выполните `python scripts/seed.py` один раз для текущей БД. Скрипт создаёт 1000 объявлений и сохраняет их ID в `load/item_ids.json`. Затем запустите k6 в Docker.

```powershell
docker compose run --rm k6 run -e RATE=100 -e DURATION=20s /scripts/k6.js
```

Мониторинг застрявших задач — отдельный процесс по cron раз в 5 минут (пример строки в `jobs/crontab.example`):

```powershell
python -m jobs.moderation_monitor
```

## Аудит после `/predict` и `/simple_predict`

После ответа клиенту решение дописывается в `logs/predictions.jsonl` через FastAPI `BackgroundTasks`, не внутри обработчика. Ошибка записи лога на ответ не влияет.

Если сервис перезапустить сразу после ответа, аудит-строка может не появиться: `BackgroundTasks` живут в том же процессе и ещё не успели выполниться. Для задач модерации так нельзя: задача и событие пишутся в БД в одной транзакции, поэтому они не теряются даже при недоступной Kafka.

## Бонус. Чистка outbox

`python -m jobs.outbox_cleanup` удаляет из `outbox` строки, опубликованные больше суток назад, и записи `processed_events` старше 7 дней. Скрипт берёт `pg_try_advisory_lock`: если замок уже занят, сразу выходит и ничего не удаляет. Строка для cron раз в сутки лежит в `jobs/crontab.example`.

## Бонус. Остановка и три воркера

По SIGTERM и SIGINT воркер дообрабатывает текущее сообщение, коммитит offset, закрывает consumer и producer и выходит с кодом 0. Пока он ждёт следующее сообщение, остановка происходит сразу.

Три процесса в одной группе `moderation-worker` делят три партиции топика `moderation.requests`: у каждого воркера ровно одна партиция.

![Группа moderation-worker: партиции 0, 1 и 2 у разных воркеров](docs/redpanda-consumer-group.png)

Порядок задач одного объявления при трёх воркерах сохраняется. Ключ сообщения — `item_id`, поэтому все задачи одного объявления попадают в одну партицию. Группа отдаёт партицию только одному воркеру, и он читает её по очереди: следующее сообщение берётся после обработки текущего. Разные объявления могут обрабатываться параллельно, одно и то же — нет.

Для трёх воркеров запустите по одной строке в разных терминалах. Если основной воркер уже работает, нужны только вторая и третья строки.

```powershell
$env:WORKER_METRICS_PORT="8001"; python -m jobs.moderation_worker
$env:WORKER_METRICS_PORT="8003"; python -m jobs.moderation_worker
$env:WORKER_METRICS_PORT="8004"; python -m jobs.moderation_worker
```

В обычной конфигурации Prometheus опрашивает один воркер. Для эксперимента с тремя процессами добавьте в `targets` задания `worker` также `host.docker.internal:8003` и `host.docker.internal:8004` и выполните `Invoke-RestMethod -Method Post http://localhost:9090/-/reload`.

## Пул соединений

Соединение с PostgreSQL занято только на время запроса к базе. И API, и воркер возвращают соединение в пул до вызова модели. Иначе по закону Литтла число занятых соединений равно частоте запросов, умноженной на время ответа: при 250 запросах в секунду и 0.2 с работы модели понадобилось бы около 50 соединений, а в пуле их 10.

Если свободного соединения нет дольше `PG_POOL_ACQUIRE_TIMEOUT_S`, клиент получает **503**, а не ждёт бесконечно.

`GET /health/live` всегда отвечает 200 без обращения к зависимостям. `GET /health/ready` проверяет PostgreSQL и Redis. При недоступной БД возвращает 503, при недоступном Redis — 200 с `status=degraded` и `redis=unavailable`. Метрики и обе проверки здоровья исключены из RED.

Для проверки на локальном стенде запустите API с короткой задержкой и выполните seed. При остановленном Redis предсказание должно вернуть 200. После запуска Redis повторный запрос увеличит `cache_requests_total{result="hit"}` без перезапуска API.

```powershell
$id = (Get-Content -Raw load/item_ids.json | ConvertFrom-Json)[0]
$url = "http://127.0.0.1:8000/simple_predict?item_id=$id"
docker compose stop redis
try {
    Invoke-RestMethod http://127.0.0.1:8000/health/ready
    Invoke-RestMethod -Method Post $url
} finally {
    docker compose start redis
}
Invoke-RestMethod -Method Post $url
Invoke-RestMethod -Method Post $url
```

## Нагрузочное тестирование

Стенд — Windows, один процесс Uvicorn, Docker с PostgreSQL 16, Redis и k6 0.54.0. В [сценарии k6](load/k6.js) используется открытая модель `constant-arrival-rate`. Каждая итерация отправляет один POST для случайного ID из 1000 подготовленных объявлений. Длительность ступени 20 с, задержка модели 0,05–0,3 с, вероятность сбоя 0, лимит модели 100, пул 10 соединений. Перед каждой ступенью удалялись все ключи `simple_predict:*` в отдельном Redis.

[CSV с результатами всех 12 прогонов](docs/k6-results.csv) содержит RPS, перцентили, долю ошибок и пропуски итераций из k6. Попадания в кэш рассчитаны по приростам счётчиков Prometheus на границах прогона по формуле панели Cache hit ratio — `hit / (hit + miss)`. Ошибки Redis учитываются отдельно. Графики показывают скользящие окна по 20 с. Перцентили Grafana приближённо вычисляются из бакетов, в таблице приведены клиентские измерения k6.

| Серия | RATE | Факт. RPS | p50 | p95 | p99 | Ошибки | Попадания в кэш | Пропуски k6 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 40 | 39,52 | 132 мс | 295 мс | 314 мс | 0% | 30,96% | 0 |
| 1 | 100 | 98,61 | 35 мс | 324 мс | 443 мс | 0% | 56,12% | 0 |
| 1 | 150 | 148,14 | 46 мс | 344 мс | 428 мс | 0% | 67,52% | 4 |
| 1 | 200 | 193,68 | 164 мс | 1,34 с | 1,62 с | 4,95% | 68,44% | 126 |
| 1 | 250 | 214,89 | 1,10 с | 1,95 с | 2,25 с | 14,43% | 62,27% | 511 |
| 1 | 450 | 201,02 | 1,28 с | 2,26 с | 5,19 с | 15,92% | 59,53% | 4707 |
| 2 | 150 | 149,12 | 13 мс | 292 мс | 377 мс | 0% | 67,06% | 2 |
| 2 | 200 | 198,72 | 9 мс | 283 мс | 360 мс | 0% | 74,73% | 0 |
| 2 | 250 | 248,32 | 20 мс | 296 мс | 427 мс | 0% | 78,84% | 34 |
| 2 | 450 | 372,60 | 689 мс | 1,30 с | 1,65 с | 6,58% | 78,52% | 1351 |

**Граница SLO.** При RATE=150 обе серии уложились в цели по отправленным запросам. В первой серии оба порога нарушены уже при 193,68 фактических RPS. В повторной серии при 248,32 RPS оба порога ещё выполнены, при 372,60 RPS уже нарушены. При RATE=200–250 результат нестабилен. В повторе при RATE=250 доля попаданий выросла с 62,27% до 78,84%, и число промахов снизилось с 1694 до 1051. Для планирования на этом стенде ориентир — около 150 RPS. Короткие тесты дают оценку предела, для проверки месячного SLO нужна история за весь период.

**Что ограничивает сервис.** На скриншоте показана вторая серия, слева направо RATE=150, 200, 250 и 450. При RATE=450 заняты все 10 соединений. Растут p99 ожидания и число таймаутов пула. Все 504 ответа 503 совпали по количеству с приростом `pg_pool_acquire_timeouts_total`. Одновременно работали максимум 43 вызова модели из 100, `model_rejected_total` не вырос. В первой серии при RATE=200 тоже было 192 ответа 503 и 192 таймаута пула. Таким образом, непосредственная причина этих отказов — ожидание соединения. При перегрузке k6 достигает лимита в 300 виртуальных пользователей. Пропущенные итерации не доходят до сервиса и не входят в долю HTTP-ошибок.

![Повторная серия k6, задержки API, занятость пула, таймауты и загрузка модели](docs/dashboard-load.png)

**Холодный и тёплый кэш.** Отдельно запустили два прогона RATE=100 по 20 с на одном наборе объявлений. Redis очищали только перед первым.

| Кэш | Факт. RPS | p50 | p95 | p99 | Ошибки | Попадания |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Холодный | 99,41 | 37,51 мс | 305,87 мс | 358,61 мс | 0% | 56,07% |
| Тёплый | 98,68 | 9,74 мс | 116,73 мс | 284,98 мс | 0% | 93,75% |

При практически одинаковой частоте запросов медиана сократилась примерно в 3,9 раза. Даже в холодном прогоне есть попадания, поскольку за 2001 запрос одни и те же объявления выбираются повторно.

## SLO и алерт

Оба [SLO](SLO.md) задаются на 30 дней. Для `POST /simple_predict` требуются 99% ответов без 5xx и 99% ответов не дольше 1 с. При 98,61 RPS каждый бюджет допускает до 2 555 971 плохого ответа за 30 дней. [Правило Prometheus](observability/prometheus/alerts.yml) проверяет расход бюджета доступности со скоростью выше 14,4 нормы на окнах 1 ч и 5 мин.

Чтобы повторить проверку, в терминале с короткими задержками остановите API, установите `$env:MODEL_FAILURE_RATE="0.2"` и заново запустите API той же командой. Для проверки нужен поток обращений к самой модели. Попадания в Redis скрывают инъекцию ошибок. На отдельном тестовом стенде во время нагрузки периодически удаляйте только ключи предсказаний для тестовых объявлений.

```powershell
docker compose run --rm k6 run -e RATE=15 -e DURATION=4m /scripts/k6.js
```

Команда для отдельного терминала со списком ID из seed, запускать одновременно с k6.

```powershell
$keys = (Get-Content -Raw load/item_ids.json | ConvertFrom-Json) | ForEach-Object { "simple_predict:$_" }
1..48 | ForEach-Object { docker compose exec -T redis redis-cli DEL @keys | Out-Null; Start-Sleep -Seconds 5 }
```

В проверочном прогоне с очисткой кэша доля ошибок составила 17,9%. Превышение порога k6 при этом ожидаемо. На [странице алертов](http://localhost:9090/alerts) виден `SimplePredictErrorBudgetBurn` в состоянии `firing`. Если в часовом окне уже много успешных запросов, четырёх минут может не хватить. После эксперимента верните `$env:MODEL_FAILURE_RATE="0"` и перезапустите API.

![Алерт SimplePredictErrorBudgetBurn](docs/alert-firing.png)

## Бонус. Bulkhead и load shedding

Синхронный вызов модели в `/predict` и при промахе кэша в `/simple_predict` берёт слот `asyncio.Semaphore`. Размер семафора — `MODEL_MAX_CONCURRENCY`, по умолчанию 100. Если слот не освободился за `MODEL_QUEUE_TIMEOUT_S` (по умолчанию 0.05 с), запрос сразу получает **503** и `Retry-After: 1`, а не встаёт в бесконечную очередь. Попадание в кэш слот не занимает. Метрики: `model_in_flight` и `model_rejected_total`.

Отдельная серия измерений до повторного прогона основной таблицы проведена с `RATE=650`, 20 с, перед каждым прогоном `FLUSHALL`, задержка модели 0.05–0.3 с. Без ограничения стояло `MODEL_MAX_CONCURRENCY=100000`, с ограничением — 20. Основная таблица выше снята при значении по умолчанию 100. p99 ниже — только по успешным ответам k6 (`expected_response:true`).

| Режим | фактический RPS | p99 успешных | ошибки |
| --- | --- | --- | --- |
| без ограничения | 151.5 | 3.06 s | 77.72% |
| `MODEL_MAX_CONCURRENCY=20` | 137.4 | 3.13 s | 81.98% |

В обоих режимах наблюдались таймауты пула. Лимит модели не поднял пропускную способность. Без ограничения сервис принял немного больше запросов. С лимитом 20 `model_rejected_total` вырос на 83, а большая часть **503** по-прежнему была `Database is busy`.

После снятия нагрузки оба режима вернулись в норму сразу. Первый контрольный `POST /simple_predict` занял 285 ms без ограничения и 102 ms с ограничением, следующие ответы были 12–21 ms.

## Бонус. Сквозной `trace_id`

Middleware берёт `trace_id` из `X-Request-ID` или создаёт новый, кладёт его в `contextvars` и возвращает в заголовке ответа. Логи API, relay и воркера пишутся в `logs/api.jsonl`, `logs/outbox_relay.jsonl` и `logs/moderation_worker.jsonl`. В каждой строке есть `trace_id`. Он сохраняется в `outbox.trace_id`, уходит в заголовке Kafka `trace_id` и подхватывается воркером. В лейблы метрик `trace_id` не попадает.

Вызов:

```powershell
$id = (Get-Content -Raw load/item_ids.json | ConvertFrom-Json)[0]
$headers = @{"X-Request-ID" = "bonus-trace-kravchenko-1"}
$body = @{item_id = $id} | ConvertTo-Json
Invoke-WebRequest -UseBasicParsing -Method Post -Uri http://127.0.0.1:8000/async_predict -Headers $headers -ContentType application/json -Body $body
```

Пример из прогона с `item_id=1049`. При новом запуске идентификаторы будут другими.

Ответ: `200`, заголовок `X-Request-ID: bonus-trace-kravchenko-1`, тело `{"task_id":799,"status":"pending"}`. Задача затем стала `completed`.

Строки трёх процессов с этим `trace_id`:

```text
{"time": "2026-12-20T13:16:25.647467+00:00", "level": "INFO", "logger": "api", "message": "POST /async_predict -> 200", "trace_id": "bonus-trace-kravchenko-1"}
{"time": "2026-12-20T13:16:26.414894+00:00", "level": "INFO", "logger": "outbox_relay", "message": "Публикуем event_id=3d080580-e6e6-48a7-a5f9-827c35ad0225", "trace_id": "bonus-trace-kravchenko-1"}
{"time": "2026-12-20T13:16:26.420089+00:00", "level": "INFO", "logger": "moderation_worker", "message": "Получено сообщение: partition=0 offset=13 key=1049", "trace_id": "bonus-trace-kravchenko-1"}
{"time": "2026-12-20T13:16:26.637833+00:00", "level": "INFO", "logger": "moderation_worker", "message": "Задача 799 выполнена: is_violation=False", "trace_id": "bonus-trace-kravchenko-1"}
```

Найти их можно так: `Select-String bonus-trace-kravchenko-1 logs\*.jsonl`.

## Тесты

Запускайте тесты в отдельном терминале с активным виртуальным окружением и настройками по умолчанию.

```powershell
pytest
```

Тесты с пометкой `integration` работают с PostgreSQL или Redis. В юнит-тестах кэша хранилище подменяется. Kafka в тестах не нужна: producer и consumer подменяются. Используйте тестовые БД и Redis. Тесты relay и очистки outbox обрабатывают также существующие строки в тестовой БД. Если БД недоступна, интеграционные тесты пропускаются.

```powershell
pytest -m "not integration"
pytest -m integration
```

## Структура

- `main.py` — приложение и обработка ошибок валидации
- `routers/predict.py` — `/predict`, `/simple_predict`, `/async_predict`, `/close`, `/moderation_result/{task_id}`
- `services/moderation.py` — правило проверки
- `services/async_moderation.py` — постановка задачи в outbox
- `services/audit.py` — запись в `logs/predictions.jsonl`
- `jobs/outbox_relay.py` — публикация outbox в Kafka
- `jobs/moderation_worker.py` — воркер модерации
- `jobs/moderation_monitor.py` — мониторинг по расписанию
- `jobs/outbox_cleanup.py` — чистка старых строк outbox
- `repositories/` — Postgres: объявления, задачи, outbox
- `clients/postgres.py`, `clients/kafka.py`, `clients/redis.py` — подключения
- `repositories/moderation_result_storage.py` — задачи модерации в PostgreSQL
- `repositories/moderation_results.py` — кэш поверх PostgreSQL и Redis
- `repositories/prediction_cache.py` — чтение, запись и удаление результата в Redis
- `db/` — миграции pgmigrate
- `docker-compose.yml` — PostgreSQL, Redis, Redpanda, Prometheus, Grafana и k6
- `observability/` — метрики, `trace_id`, Prometheus и дашборд Grafana
- `db/migrations/V004__outbox_trace_id.sql` — `trace_id` в outbox
- `load/k6.js` — открытая модель нагрузки на `/simple_predict`
- `SLO.md` — SLO, SLI и бюджет ошибок
- `scripts/seed.py` — объявления для нагрузочного теста
- `tests/` — тесты правила, HTTP API, outbox, воркера и мониторинга
