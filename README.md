# Сервис модерации объявлений

HTTP API на FastAPI. По данным объявления сервис решает, есть ли в нём нарушение.

Ответ `POST /predict` — одно булево значение:

- `true` — нарушение есть;
- `false` — нарушения нет.

## Правило

На этом этапе проверка наивная:

- подтверждённый продавец публикует объявление без нарушений;
- неподтверждённый продавец публикует без нарушений только если у объявления есть хотя бы одно изображение.

## Запуск

Нужен Python 3.12.

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
fastapi dev
```

Сервис поднимается на `http://127.0.0.1:8000`. Документация доступна на `http://127.0.0.1:8000/docs`.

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

```powershell
docker compose up -d --wait postgres
pgmigrate -d db -t latest migrate
```

Посмотреть применённые миграции: `pgmigrate -d db info`.

## Кэш результатов

Сохранённый результат задачи читается из Redis, ключ `prediction:{task_id}`. Если ключа нет, сервис берёт строку из PostgreSQL и кладёт её в кэш на 10 минут. Когда воркер записывает результат или объявление закрывают через `POST /close?item_id=1`, ключ удаляется сразу, не дожидаясь TTL. Вместе с удалением меняется версия ключа: ответ, прочитанный из базы до инвалидации, в Redis уже не записывается. Если Redis недоступен, чтение идёт в БД.

```powershell
docker compose up -d --wait redis
```

## Предсказание по id объявления

`POST /simple_predict?item_id=1`

Сервис одним запросом с `JOIN` берёт объявление и продавца из БД и применяет то же правило, что и `/predict`. Ответ тоже `true` или `false`.

- **400** — `item_id` не передан, не целое число или не больше нуля;
- **404** — объявления нет в БД;
- **500** — ошибка при обращении к БД.

## Асинхронная модерация

Долгое предсказание не держит HTTP-запрос. Клиент ставит задачу и потом сам спрашивает результат.

1. `POST /async_predict` с телом `{"item_id": 1}` — сервис в одной транзакции пишет задачу в `moderation_results` (статус `pending`) и событие в таблицу `outbox`, сразу отвечает `{"task_id": ..., "status": "pending"}`. В Kafka обработчик не ходит.
2. Отдельный процесс `jobs.outbox_relay` забирает неотправленные строки из outbox и публикует их в топик `moderation.requests`.
3. Отдельный процесс `jobs.moderation_worker` читает топик, делает то же предсказание, что `/simple_predict`, и сохраняет результат.
4. `GET /moderation_result/{task_id}` возвращает `{task_id, status, is_violation, error_message}`.

Закрытое объявление повторно в очередь не ставится: `POST /async_predict` отвечает **409**. Создание задачи и закрытие блокируют одну и ту же строку, поэтому при одновременных запросах новая задача не остаётся.

Старые ручки `/predict` и `/simple_predict` работают как раньше.

## Окружение, сервис, relay и воркер

Нужны Python 3.12 и запущенный Docker Desktop. Команды — из корня проекта, каждая в своём терминале.

```powershell
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker compose up -d --wait
docker compose exec -T redpanda rpk topic create moderation.requests -p 3
docker compose exec -T redpanda rpk topic create moderation.requests.dlq -p 1
pgmigrate -d db -t latest migrate
```

Топики достаточно создать один раз. Повторный `rpk topic create` не мешает: скрипт `docker/redpanda/create_topics.sh` делает то же самое.

Терминал 1 — HTTP API:

```powershell
fastapi dev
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

Запустить три воркера (каждый в своём терминале):

```powershell
python -m jobs.moderation_worker
```

## Тесты

```powershell
pytest
```

Тесты с пометкой `integration` работают с PostgreSQL и Redis. Юнит-тесты кэша библиотеку не вызывают: хранилище подменяется. Kafka в тестах не нужна: producer и consumer подменяются. Данные создаются фикстурами и удаляются после каждого теста, поэтому прогон можно повторять. Если БД недоступна, интеграционные тесты пропускаются.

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
- `repositories/prediction_cache.py` — чтение, запись и удаление результата в Redis
- `db/` — миграции pgmigrate
- `docker-compose.yml` — PostgreSQL, Redis и Redpanda
- `tests/` — тесты правила, HTTP API, outbox, воркера и мониторинга
