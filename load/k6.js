// Нагрузка на POST /simple_predict. Запуск:
//   docker compose run --rm k6 run -e RATE=20 -e DURATION=30s /scripts/k6.js

import http from 'k6/http';
import { SharedArray } from 'k6/data';

const BASE = __ENV.BASE_URL || 'http://localhost:8000';
const RATE = Number(__ENV.RATE || 10);
const DURATION = __ENV.DURATION || '30s';

const itemIds = new SharedArray('items', function () {
  return JSON.parse(open('/scripts/item_ids.json'));
});

export const options = {
  scenarios: {
    simple_predict: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 50,
      // fastapi dev на Windows крутит select(): около 500 сокетов процесс уже не держит.
      maxVUs: 300,
    },
  },
  thresholds: {
    // Пороги совпадают с SLO из SLO.md: не больше 1% ошибок и p99 быстрее 1 секунды.
    http_req_failed: ['rate<=0.01'],
    http_req_duration: ['p(99)<=1000'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const itemId = itemIds[Math.floor(Math.random() * itemIds.length)];
  http.post(`${BASE}/simple_predict?item_id=${itemId}`);
}
