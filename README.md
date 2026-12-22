# Сервис модерации объявлений

Итоговый проект курса «Основы backend-разработки». HTTP API на FastAPI принимает объявление и решает, есть ли в нём нарушение. Синхронный ответ, PostgreSQL, Redis, Kafka, воркеры, мониторинг и нагрузочные проверки собраны в одном сервисе.

## Запуск и проверка

- [Запуск окружения, API, relay, воркера и cron-задач](#окружение-сервис-relay-и-воркер)
- [Unit- и интеграционные тесты](#тесты)
- [Нагрузочное тестирование и скриншот дашборда](#нагрузочное-тестирование)
- [Проверка мониторинга и алерта](#slo-и-алерт)
- [Сквозной `trace_id`](#сквозной-trace_id)
- [Скринкаст](docs/screencast.mp4)
- [SLO](SLO.md)

Скринкаст лежит в [docs/screencast.mp4](docs/screencast.mp4), длительность 1 минута 37 секунд. В кадре есть HTTP API, сообщение в Kafka, обработка воркером, получение результата модерации, изменение счётчиков кэша и TTL в Redis, `/metrics` и дашборд Grafana.

## Архитектура

- `routes/` — HTTP-обработчики, валидация и преобразование ошибок в HTTP-ответы.
- `services/` — правило модерации, постановка асинхронной задачи, закрытие объявления, аудит.
- `repositories/` — PostgreSQL и кэш. SQL задач модерации вынесен в `moderation_result_storage.py`, Redis — в `prediction_cache.py`.
- `clients/postgres/`, `clients/redis/`, `clients/kafka/` — отдельные клиенты внешних сервисов.
- `models/` и `schemas/` — модели хранения и входные схемы API.
- `workers/` — воркер модерации.
- `jobs/` — relay, мониторинг очереди и чистка outbox в отдельных процессах.
- `observability/` — метрики, JSON-логи, `trace_id`, Prometheus и Grafana.
- `migrations/` — миграции pgmigrate.
- `load/` — сценарий k6.
- `settings.py` — адреса и лимиты внешних зависимостей из переменных окружения.

## Правило модерации

`POST /predict` возвращает `true`, если продавец не подтверждён и у объявления нет фотографий. Во всех остальных случаях ответ — `false`.

## Проверки кэша после ревью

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

Для этого объявления ответ будет `true`.

Все поля обязательны. `seller_id` и `item_id` больше нуля, `name` не пустое, `images_qty` не меньше нуля. Неверный тип или пропущенное поле возвращает **400**. Ошибка при сохранении решения возвращает **500**.

## База данных

Продавцы и объявления хранятся в PostgreSQL. Таблицы `users` и `advertisements` связаны через `advertisements.seller_id → users.id`. При удалении продавца его объявления удаляются вместе с ним.

Список применённых миграций показывает `pgmigrate -d . info`.

## Кэш результатов

Сохранённый результат задачи читается из Redis, ключ `prediction:{task_id}`. Если ключа нет, сервис берёт строку из PostgreSQL и кладёт её в кэш на 10 минут. Когда воркер записывает результат или объявление закрывают через `POST /close?item_id=1`, ключ удаляется сразу, не дожидаясь TTL. Вместе с удалением меняется версия ключа: ответ, прочитанный из базы до инвалидации, в Redis уже не записывается. Если Redis недоступен, чтение идёт в БД.

Для синхронного результата используется ключ `simple_predict:{item_id}` с тем же TTL. Десять минут позволяют повторно использовать решение при частых чтениях и ограничивают срок жизни устаревшего значения при сбое инвалидации. Перед обращением к БД репозиторий запоминает версию ключа. После вычисления Lua-скрипт проверяет версию и записывает результат атомарно. Если во время вычисления прошёл `/close`, начатый запрос может вернуть результат клиенту, но при работающем Redis он уже не восстановит удалённый ключ.

Если Redis недоступен при `/close`, процесс API запоминает ключи, которые не удалось удалить. До успешного повтора удаления API читает данные из PostgreSQL и не записывает устаревшие ответы в кэш. После восстановления Redis первое обращение к каждому такому ключу повторяет инвалидацию. Для закрытого объявления `/simple_predict` возвращает 409, а для удалённой задачи `/moderation_result/{task_id}` возвращает 404.

Список повторов хранится в памяти одного процесса API до истечения TTL. При перезапуске API во время сбоя или работе нескольких экземпляров нужна общая очередь инвалидаций для такой же гарантии.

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
3. Отдельный процесс `workers.moderation_worker` читает топик, делает то же предсказание, что `/simple_predict`, и сохраняет результат.
4. `GET /moderation_result/{task_id}` возвращает `{task_id, status, is_violation, error_message}`.

Закрытое объявление повторно в очередь не ставится: `POST /async_predict` отвечает **409**. Создание задачи и закрытие блокируют одну и ту же строку, поэтому при одновременных запросах новая задача не остаётся.

`/predict` и `/simple_predict` по-прежнему отвечают `true` или `false`. Если модель не успела за `MODEL_TIMEOUT_S`, клиент получает **503**. Если свободного слота модели нет за `MODEL_QUEUE_TIMEOUT_S`, тоже **503** и заголовок `Retry-After`.

## Окружение, сервис, relay и воркер

Нужны Python 3.12 и запущенный Docker Desktop. Команды выполняются из корня проекта в PowerShell. Создайте окружение один раз и активируйте его в каждом новом терминале командой `.\.venv\Scripts\Activate.ps1`. Если обновляете предыдущую версию, сначала остановите API, relay, воркеры и cron-задачи. [Миграция V005](migrations/V005__rename_items_to_advertisements.sql) переименует `items` в `advertisements` с сохранением данных. После миграции запускайте процессы из обновлённого кода.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker compose up -d --wait
docker compose exec -T redpanda rpk topic create moderation.requests -p 3
docker compose exec -T redpanda rpk topic create moderation.requests.dlq -p 1
pgmigrate -d . -t latest migrate
python scripts/seed.py
```

Топики достаточно создать один раз. Для проверки API и нагрузки `scripts/seed.py` создаёт 1000 объявлений и сохраняет их ID в `load/item_ids.json`. Повторный запуск добавит ещё 1000 объявлений и заменит список ID.

Для демонстрации задайте короткую задержку в терминалах API и воркера перед запуском. По умолчанию модель отвечает за 0,1–6 с при таймауте 3 с, поэтому часть запросов может получить HTTP 503.

```powershell
$env:MODEL_DELAY_MIN_S="0.05"
$env:MODEL_DELAY_MAX_S="0.3"
$env:MODEL_FAILURE_RATE="0"
```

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
python -m workers.moderation_worker
```

Redpanda Console: `http://localhost:8080`. Документация API: `http://127.0.0.1:8000/docs`.
Prometheus: `http://localhost:9090`. Grafana: `http://localhost:3000`, дашборд «Модерация» появляется сам после `docker compose up -d`.

Prometheus опрашивает API на порту 8000, воркер на 8001 и relay на 8002 каждые 5 секунд. На [странице targets](http://localhost:9090/targets) должны быть три `UP`. [Дашборд Grafana](http://localhost:3000/d/moderation/moderacija) и источник данных подключены через provisioning. Метрики API открываются на `http://127.0.0.1:8000/metrics`.

В четвёртом терминале проверьте готовность API и дважды запросите прогноз для одного объявления.

```powershell
$api = "http://127.0.0.1:8000"
$id = (Get-Content -Raw load/item_ids.json | ConvertFrom-Json)[0]
Invoke-RestMethod "$api/health/live"
Invoke-RestMethod "$api/health/ready"
1..2 | ForEach-Object {
    Invoke-RestMethod -Method Post "$api/simple_predict?item_id=$id"
    ((Invoke-WebRequest -UseBasicParsing "$api/metrics").Content -split "\n") |
        Select-String '^(http_requests_total.*simple_predict|cache_requests_total)'
}
```

При пустом кэше первый запрос увеличит `miss`, второй — `hit`. В Grafana проверьте графики запросов, модели и Redis. После [асинхронного запроса](#сквозной-trace_id) проверьте сообщения воркера и outbox. Дайте Prometheus собрать несколько точек.

| Переменная | По умолчанию | Назначение |
| --- | ---: | --- |
| `MODEL_DELAY_MIN_S` / `MODEL_DELAY_MAX_S` | 0.1 / 6 | Границы задержки в секундах |
| `MODEL_FAILURE_RATE` | 0 | Вероятность ModelError от 0 до 1 |
| `MODEL_TIMEOUT_S` | 3 | Таймаут модели в секундах. Воркер повторяет временную ошибку |
| `MODEL_MAX_CONCURRENCY` / `MODEL_QUEUE_TIMEOUT_S` | 100 / 0.05 | Число слотов модели и время ожидания слота |
| `PG_POOL_MAX` / `PG_POOL_ACQUIRE_TIMEOUT_S` | 10 / 1 | Лимит пула и время ожидания соединения |
| `WORKER_METRICS_PORT` / `RELAY_METRICS_PORT` | 8001 / 8002 | Порты метрик. При изменении обновите цели в `observability/prometheus/prometheus.yml` |
| `REDIS_SOCKET_TIMEOUT_S` | 0.15 | Таймауты подключения и операций Redis в секундах |

Для нагрузки остановите обычный API в первом терминале и запустите один процесс с короткой задержкой. Команда ниже повторяет замеры без автоматической перезагрузки.

```powershell
$env:MODEL_DELAY_MIN_S="0.05"
$env:MODEL_DELAY_MAX_S="0.3"
$env:MODEL_FAILURE_RATE="0"
python -m uvicorn main:app --host 0.0.0.0 --port 8000 --no-access-log
```

Запустите k6 в четвёртом терминале с ID из `load/item_ids.json`.

```powershell
docker compose run --rm k6 run -e RATE=100 -e DURATION=20s /scripts/k6.js
```

Мониторинг застрявших задач — отдельный процесс по cron раз в 5 минут. Чистка outbox запускается раз в сутки. Для Linux замените путь к проекту в [примере расписания](jobs/crontab.example) и добавьте обе строки через `crontab -e`. Команды создают каталог `logs` и пишут вывод в `logs/cron.log`. На Windows те же команды можно поставить в Планировщик заданий. Разовый запуск:

```powershell
python -m jobs.moderation_monitor
python -m jobs.outbox_cleanup
```

Обе cron-задачи выводят JSON. Каждый запуск получает свой `trace_id`, в том числе при занятой блокировке (`status=skipped`, `reason=lock_busy`). Монитор также сохраняет результаты в `logs/moderation_monitor.log`. В записи успешной очистки указаны результаты удаления из `outbox` и `processed_events`. При ошибке очистка возвращает код 1 и пишет JSON с причиной в stderr.

## Аудит после `/predict` и `/simple_predict`

После ответа клиенту FastAPI `BackgroundTasks` записывает решение и `trace_id` запроса в `logs/predictions.jsonl`. Ошибка записи лога на ответ не влияет.

Если сервис перезапустить сразу после ответа, аудит-строка может не появиться: `BackgroundTasks` живут в том же процессе и ещё не успели выполниться. Для задач модерации так нельзя: задача и событие пишутся в БД в одной транзакции, поэтому они не теряются даже при недоступной Kafka.

## Чистка outbox

`python -m jobs.outbox_cleanup` удаляет из `outbox` строки, опубликованные больше суток назад, и записи `processed_events` старше 7 дней. Скрипт берёт `pg_try_advisory_lock`: если замок уже занят, сразу выходит и ничего не удаляет. Строка для cron раз в сутки лежит в `jobs/crontab.example`.

## Остановка и три воркера

По SIGTERM и SIGINT воркер дообрабатывает текущее сообщение, коммитит offset, закрывает consumer и producer и выходит с кодом 0. Пока он ждёт следующее сообщение, остановка происходит сразу.

Три процесса в одной группе `moderation-worker` делят три партиции топика `moderation.requests`: у каждого воркера ровно одна партиция.

![Группа moderation-worker: партиции 0, 1 и 2 у разных воркеров](docs/redpanda-consumer-group.png)

Порядок задач одного объявления при трёх воркерах сохраняется. Ключ сообщения — `item_id`, поэтому все задачи одного объявления попадают в одну партицию. Группа отдаёт партицию только одному воркеру, и он читает её по очереди: следующее сообщение берётся после обработки текущего. Разные объявления могут обрабатываться параллельно, одно и то же — нет.

Для трёх воркеров запустите по одной строке в разных терминалах. Если основной воркер уже работает, нужны только вторая и третья строки.

```powershell
$env:WORKER_METRICS_PORT="8001"; python -m workers.moderation_worker
$env:WORKER_METRICS_PORT="8003"; python -m workers.moderation_worker
$env:WORKER_METRICS_PORT="8004"; python -m workers.moderation_worker
```

В обычной конфигурации Prometheus опрашивает один воркер. Для эксперимента с тремя процессами добавьте в `targets` задания `worker` также `host.docker.internal:8003` и `host.docker.internal:8004` и выполните `Invoke-RestMethod -Method Post http://localhost:9090/-/reload`.

## Пул соединений

Соединение с PostgreSQL занято только на время запроса к базе. И API, и воркер возвращают соединение в пул до вызова модели. Иначе по закону Литтла число занятых соединений равно частоте запросов, умноженной на время ответа: при 250 запросах в секунду и 0.2 с работы модели понадобилось бы около 50 соединений, а в пуле их 10.

Если свободного соединения нет дольше `PG_POOL_ACQUIRE_TIMEOUT_S`, клиент получает **503**, а не ждёт бесконечно.

`GET /health/live` всегда отвечает 200 без обращения к зависимостям. `GET /health/ready` проверяет PostgreSQL и Redis. При недоступной БД возвращает 503, при недоступном Redis — 200 с `status=degraded` и `redis=unavailable`. Метрики и обе проверки здоровья исключены из RED.

Для проверки на локальном стенде запустите API с короткой задержкой и используйте ID из шага подготовки данных. При остановленном Redis предсказание должно вернуть 200. После запуска Redis повторный запрос увеличит `cache_requests_total{result="hit"}` без перезапуска API.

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

Стенд — Windows, один процесс Uvicorn, Docker с PostgreSQL 16, Redis и k6 0.54.0. В [сценарии k6](load/k6.js) используется открытая модель `constant-arrival-rate`. Каждая итерация отправляет один POST для случайного ID из 1000 подготовленных объявлений. Длительность ступени 20 с, задержка модели 0,05–0,3 с, вероятность сбоя 0, лимит модели 100, пул 10 соединений. Перед каждой ступенью на изолированном стенде очищали Redis командой `FLUSHALL`.

[CSV с результатами](docs/k6-results.csv) содержит RPS, перцентили, долю ошибок и пропуски итераций из k6. Попадания в кэш рассчитаны по приростам счётчиков на границах прогона: `hit / (hit + miss)`. Ошибки Redis учитываются отдельно и в эту долю не входят. Перцентили в таблице — клиентские измерения k6.

| RATE | Факт. RPS | p50 | p95 | p99 | Ошибки | Попадания в кэш | Пропуски k6 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 40 | 39,73 | 130 мс | 291 мс | 312 мс | 0% | 30,96% | 0 |
| 150 | 149,49 | 7 мс | 292 мс | 381 мс | 0% | 67,40% | 0 |
| 250 | 124,33 | 1,88 с | 3,37 с | 8,79 с | 42,32% | 35,78% | 2260 |
| 450 | 120,70 | 2,15 с | 4,68 с | 11,85 с | 57,86% | 22,25% | 6394 |

**Граница SLO.** При RATE=40 и RATE=150 оба порога выполнены. При RATE=250 фактическая скорость уже 124,33 RPS, p99 = 8,79 с, ошибок 42,32%: оба SLO нарушены. Для планирования на этом стенде ориентир — около 150 RPS.

**Что ограничивает сервис.** На перегрузке Redis не успевает ответить за `REDIS_SOCKET_TIMEOUT_S`, промах кэша уходит в PostgreSQL, пул из 10 соединений заканчивается, и клиент получает 503. На дашборде в это время заняты все соединения, растут ожидание пула и таймауты. Одновременных вызовов модели меньше лимита 100. Прогон для скриншота шёл 60 с при `RATE=450`: фактически 207,91 RPS, p99 3,09 с, ошибок 4,13%, пропущено 14203 итерации. Перед скриншотом дополнительно поставили несколько `/async_predict`, чтобы на панелях воркера были завершённые задачи.

![Дашборд во время нагрузки: RED, пул, модель, кэш, воркер, outbox и SLO](docs/dashboard-load.png)

**Холодный и тёплый кэш.** Два прогона RATE=100 по 20 с на одном наборе объявлений. Redis очищали только перед первым.

| Кэш | Факт. RPS | p50 | p95 | p99 | Ошибки | Попадания |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Холодный | 99,47 | 16 мс | 277 мс | 307 мс | 0% | 56,80% |
| Тёплый | 98,96 | 8 мс | 115 мс | 275 мс | 0% | 93,35% |

При почти той же частоте запросов медиана на тёплом кэше примерно в 2 раза ниже. Даже в холодном прогоне есть попадания, потому что одни и те же объявления выбираются повторно.

## SLO и алерт

Оба [SLO](SLO.md) задаются на 30 дней. Для `POST /simple_predict` требуются 99% ответов без 5xx и 99% ответов не дольше 1 с. При 99,47 RPS каждый бюджет допускает до 2 578 262 плохих ответов за 30 дней. [Правило Prometheus](observability/prometheus/alerts.yml) проверяет расход бюджета доступности со скоростью выше 14,4 нормы на окнах 1 ч и 5 мин.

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

## Bulkhead и load shedding

Синхронный вызов модели в `/predict` и при промахе кэша в `/simple_predict` берёт слот `asyncio.Semaphore`. Размер семафора — `MODEL_MAX_CONCURRENCY`, по умолчанию 100. Если слот не освободился за `MODEL_QUEUE_TIMEOUT_S` (по умолчанию 0.05 с), запрос сразу получает **503** и `Retry-After: 1`, а не встаёт в бесконечную очередь. Попадание в кэш слот не занимает. Метрики: `model_in_flight`, `model_rejected_total` и `model_concurrency_limit`.

На прогоне для скриншота лимит модели не был узким местом: сначала переставал успевать Redis, затем заканчивался пул базы.

## Сквозной `trace_id`

Middleware берёт `trace_id` из `X-Request-ID` или создаёт новый, кладёт его в `contextvars` и возвращает в заголовке ответа. Логи API, relay и воркера пишутся в `logs/api.jsonl`, `logs/outbox_relay.jsonl` и `logs/moderation_worker.jsonl`. В каждой строке есть `trace_id`. Он сохраняется в `outbox.trace_id`, уходит в заголовке Kafka `trace_id` и подхватывается воркером. В лейблы метрик `trace_id` не попадает.

Создайте задачу для объявления из `scripts/seed.py`. Команды генерируют новый идентификатор запроса, ждут завершения задачи до 30 секунд и выводят связанные строки логов.

```powershell
$api = "http://127.0.0.1:8000"
$id = (Get-Content -Raw load/item_ids.json | ConvertFrom-Json)[0]
$trace = "moderation-" + [guid]::NewGuid().ToString("N").Substring(0,8)
$body = @{item_id = $id} | ConvertTo-Json
$response = Invoke-WebRequest -UseBasicParsing -Method Post -Uri "$api/async_predict" -Headers @{"X-Request-ID" = $trace} -ContentType application/json -Body $body
$response.Headers["X-Request-ID"]
$task = $response.Content | ConvertFrom-Json
$task
$url = "$api/moderation_result/$($task.task_id)"
for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Seconds 1
    $result = Invoke-RestMethod $url
    if ($result.status -ne "pending") { break }
}
$result
Select-String -SimpleMatch -Pattern $trace -Path logs\api.jsonl,logs\outbox_relay.jsonl,logs\moderation_worker.jsonl
```

В [скринкасте](docs/screencast.mp4) для `item_id=2` API вернул HTTP 200, заголовок `X-Request-ID: moderation-0bb96b11` и тело `{"task_id":2,"status":"pending"}`. В топике `moderation.requests` команда `rpk topic consume` показала `partition=2 offset=1 headers=trace_id=moderation-0bb96b11`. При повторении идентификаторы и позиция в Kafka могут отличаться.

**Записи API, relay и воркера для этой задачи**

```jsonl
{"time": "2026-12-20T20:19:12.028112+00:00", "level": "INFO", "logger": "api", "message": "POST /async_predict -> 200", "trace_id": "moderation-0bb96b11"}
{"time": "2026-12-20T20:19:13.017698+00:00", "level": "INFO", "logger": "outbox_relay", "message": "Публикуем event_id=1b04818e-01cd-4a69-87fd-624703babb58", "trace_id": "moderation-0bb96b11"}
{"time": "2026-12-20T20:19:13.027897+00:00", "level": "INFO", "logger": "moderation_worker", "message": "Получено сообщение: partition=2 offset=1 key=2", "trace_id": "moderation-0bb96b11"}
{"time": "2026-12-20T20:19:13.382896+00:00", "level": "INFO", "logger": "moderation_worker", "message": "Задача 2 выполнена: is_violation=False", "trace_id": "moderation-0bb96b11"}
```

**Ответ `GET /moderation_result/2` после обработки**

```json
{"task_id":2,"status":"completed","is_violation":false,"error_message":null}
```

При первом чтении счётчик `miss` вырос с 0 до 1, а Redis вернул TTL 600 с. Второй запрос увеличил `hit` с 0 до 1. Число промахов осталось равным 1, TTL уменьшился до 591 с. Чтобы проверить это на своей задаче, сравните счётчики до и после повторного чтения без параллельной нагрузки.

```powershell
function Show-CacheCounters {
    ((Invoke-WebRequest -UseBasicParsing "$api/metrics").Content -split "\n") |
        Select-String '^cache_requests_total'
}
Show-CacheCounters
Invoke-RestMethod $url
Show-CacheCounters
docker compose exec -T redis redis-cli TTL "prediction:$($task.task_id)"
```

## Тесты

Откройте отдельный терминал в корне проекта и активируйте `.venv`. Для unit-тестов внешние сервисы не нужны. В обоих наборах тестов producer и consumer Kafka заменены моками.

```powershell
pytest -m "not integration"
```

Интеграционные тесты обращаются к настоящим PostgreSQL и Redis. Тесты relay и очистки могут затрагивать уже существующие записи outbox, поэтому используйте [отдельное окружение](docker-compose.test.yml). Следующие команды запускают его на портах 25435 и 26379, применяют миграции и проверяют повторяемость тестов.

```powershell
docker compose -p moderation-tests -f docker-compose.test.yml up -d --wait
$env:DATABASE_URL = "postgresql://postgres:postgres@127.0.0.1:25435/moderation_test"
$env:REDIS_URL = "redis://127.0.0.1:26379/0"
pgmigrate -d . -c $env:DATABASE_URL -t latest migrate
pytest -m integration -rs
pytest -m integration -rs
```

Проверьте, что нет пропусков из-за недоступности БД или Redis. В этом же терминале можно запустить весь набор командой `pytest`. После проверки удалите только тестовое окружение и закройте терминал, чтобы его переменные не влияли на запуск API.

```powershell
docker compose -p moderation-tests -f docker-compose.test.yml down -v
```

## Структура

- `main.py` — приложение и обработка ошибок валидации
- `routes/predict.py` — `/predict`, `/simple_predict`, `/async_predict`, `/close`, `/moderation_result/{task_id}`
- `routes/health.py` и `services/health.py` — проверки доступности зависимостей
- `services/moderation.py` — правило проверки
- `services/async_moderation.py` — постановка задачи в outbox
- `services/audit.py` — запись в `logs/predictions.jsonl`
- `jobs/outbox_relay.py` — публикация outbox в Kafka
- `workers/moderation_worker.py` — воркер модерации
- `jobs/moderation_monitor.py` — мониторинг по расписанию
- `jobs/outbox_cleanup.py` — чистка старых строк outbox
- `repositories/` — Postgres: объявления, задачи, outbox
- `clients/postgres/`, `clients/kafka/`, `clients/redis/` — подключения
- `repositories/moderation_result_storage.py` — задачи модерации в PostgreSQL
- `repositories/moderation_results.py` — кэш поверх PostgreSQL и Redis
- `repositories/prediction_cache.py` — чтение, запись и удаление результата в Redis
- `migrations/` — миграции pgmigrate
- `docker-compose.yml` — PostgreSQL, Redis, Redpanda, Prometheus, Grafana и k6
- `observability/` — метрики, `trace_id`, Prometheus и дашборд Grafana
- `migrations/V004__outbox_trace_id.sql` — `trace_id` в outbox
- `load/k6.js` — открытая модель нагрузки на `/simple_predict`
- `SLO.md` — SLO, SLI и бюджет ошибок
- `scripts/seed.py` — объявления для нагрузочного теста
- `tests/` — тесты правила, HTTP API, outbox, воркера и мониторинга
