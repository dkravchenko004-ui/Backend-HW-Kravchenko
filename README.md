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

## Предсказание по id объявления

`POST /simple_predict?item_id=1`

Сервис одним запросом с `JOIN` берёт объявление и продавца из БД и применяет то же правило, что и `/predict`. Ответ тоже `true` или `false`.

- **400** — `item_id` не передан, не целое число или не больше нуля;
- **404** — объявления нет в БД;
- **500** — ошибка при обращении к БД.

## Тесты

```powershell
pytest
```

Тесты с пометкой `integration` работают с PostgreSQL. Перед ними нужно поднять контейнер и применить миграции. Данные создаются фикстурами и удаляются после каждого теста, поэтому прогон можно повторять. Если БД недоступна, эти тесты пропускаются.

## Структура

- `main.py` — приложение и обработка ошибок валидации
- `routers/predict.py` — обработчики `/predict` и `/simple_predict`
- `services/moderation.py` — правило проверки
- `repositories/moderation.py` — сохранение решения
- `repositories/users.py`, `repositories/items.py` — продавцы и объявления в PostgreSQL
- `clients/postgres.py` — подключение к БД
- `models/` — модели записей из БД
- `schemas/predict.py` — входные данные
- `db/` — конфиг и миграции pgmigrate
- `docker-compose.yml` — PostgreSQL
- `tests/` — тесты правила, HTTP API и работы с БД
