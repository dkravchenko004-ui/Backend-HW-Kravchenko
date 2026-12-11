#!/usr/bin/env sh
# Создаёт топики модерации. Запуск из корня проекта: sh docker/redpanda/create_topics.sh
set -e

# 3 партиции: задачи одного объявления (ключ item_id) попадают в одну партицию.
docker compose exec -T redpanda rpk topic create moderation.requests -p 3 || true
# Сюда уходят сообщения, которые не удалось обработать.
docker compose exec -T redpanda rpk topic create moderation.requests.dlq -p 1 || true

docker compose exec -T redpanda rpk topic list
