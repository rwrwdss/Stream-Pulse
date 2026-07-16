<div align="center">

# StreamPulse

**Система аналитики и метрик в реальном времени для стриминговой платформы**

Зрители шлют heartbeat каждые 5 секунд — стримеры видят актуальное число зрителей с минимальной задержкой.

<br/>

![Go](https://img.shields.io/badge/Go-1.25-00ADD8?style=for-the-badge&logo=go&logoColor=white)
![Gin](https://img.shields.io/badge/Gin-HTTP-00ADD8?style=for-the-badge&logo=go&logoColor=white)
![gRPC](https://img.shields.io/badge/gRPC-API-244C5A?style=for-the-badge&logo=google&logoColor=white)
![Protobuf](https://img.shields.io/badge/Protobuf-Contracts-4285F4?style=for-the-badge&logo=google&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-Events-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Counters-DC382D?style=for-the-badge&logo=redis&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-History-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![WebSocket](https://img.shields.io/badge/WebSocket-Realtime-010101?style=for-the-badge&logo=socketdotio&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Zap](https://img.shields.io/badge/Zap-Logging-6C3BEB?style=for-the-badge&logo=go&logoColor=white)

<br/>

[![License](https://img.shields.io/badge/License-MIT-blue?style=flat-square)](LICENSE)
[![Go Report](https://img.shields.io/badge/Go_Report-passing-brightgreen?style=flat-square)](https://goreportcard.com/)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen?style=flat-square)](https://github.com/rwrwdss/Stream-Pulse/pulls)

</div>

---

## Обзор

StreamPulse — монорепозиторий из трёх микросервисов для highload-сценария:

| Сервис | Роль | Порт |
|--------|------|------|
| **Ingestion** | Приём heartbeat от зрителей → Kafka | `8080` |
| **Analytics** | Агрегация, подсчёт зрителей, gRPC API | `9090` |
| **Dashboard** | WebSocket для стримеров | `8081` |

**Целевые метрики:** до **100 000 RPS** на запись, latency чтения **< 50 ms**.

---

## Архитектура

```mermaid
flowchart LR
    V[Зрители] -->|HTTP POST| I[Ingestion]
    I -->|Protobuf| K[(Kafka)]
    K --> A[Analytics]
    A <-->|ZSET| R[(Redis)]
    A -->|Batch INSERT| P[(PostgreSQL)]
  S[Стримеры] <-->|WebSocket| D[Dashboard]
    D <-->|gRPC| A
```

**Поток данных:**
1. Зритель отправляет `POST /api/v1/heartbeat` каждые 5 сек
2. Ingestion валидирует запрос и публикует событие в Kafka
3. Analytics читает Kafka, обновляет счётчики в Redis, пишет историю в PostgreSQL батчами
4. Dashboard стримит обновления стримеру через WebSocket

---

## Стек

| Категория | Технологии |
|-----------|------------|
| Язык | Go 1.25 |
| HTTP | Gin |
| Межсервисное API | gRPC + Protobuf |
| Очередь | Apache Kafka (segmentio/kafka-go) |
| Кэш / live-счётчики | Redis |
| Хранилище истории | PostgreSQL (pgx) |
| Realtime | Gorilla WebSocket |
| Логирование | Zap (JSON) |
| Инфраструктура | Docker Compose |

**Паттерны:** graceful shutdown, worker pool, connection pooling, batch processing.

---

## Быстрый старт

### Требования

- Go 1.25+
- Docker & Docker Compose
- `protoc` (для генерации gRPC, опционально)

### Запуск всего стека

```bash
git clone https://github.com/rwrwdss/Stream-Pulse.git
cd Stream-Pulse

make up
```

### Проверка

```bash
# Health
curl http://localhost:8080/health
curl http://localhost:8081/health

# Heartbeat от зрителя
curl -X POST http://localhost:8080/api/v1/heartbeat \
  -H "Content-Type: application/json" \
  -d '{"stream_id":"stream-1","viewer_id":"viewer-1"}'
```

WebSocket для стримера:

```
ws://localhost:8081/ws/streams/stream-1/viewers
```

Ответ:

```json
{"stream_id":"stream-1","count":1,"updated_at":1721123456789}
```

### Остановка

```bash
make down
```

---

## Локальная разработка

```bash
# Сборка бинарников
make build

# Тесты
make test

# Генерация protobuf
make proto

# Зависимости
make tidy
```

Инфраструктура (Kafka, Redis, Postgres) поднимается через Compose; сервисы можно запускать отдельно из `bin/`.

---

## Структура репозитория

```
streampulse/
├── api/proto/              # Protobuf контракты
├── api/gen/                # Сгенерированный gRPC код
├── build/                  # Dockerfiles
├── cmd/
│   ├── ingestion/          # Точка входа: приём данных
│   ├── analytics/          # Точка входа: агрегация
│   └── dashboard/          # Точка входа: WebSocket
├── internal/
│   ├── ingestion/          # HTTP handlers, Kafka producer
│   ├── analytics/          # Kafka consumer, Redis, Postgres, gRPC
│   ├── dashboard/          # WebSocket, gRPC client
│   └── pkg/                # config, logger, shutdown, workerpool, retry
├── deployments/            # docker-compose.yaml
└── Makefile
```

---

## API

### Ingestion (HTTP)

| Метод | Endpoint | Описание |
|-------|----------|----------|
| `GET` | `/health` | Health check |
| `POST` | `/api/v1/heartbeat` | Heartbeat зрителя |

**Тело запроса:**

```json
{
  "stream_id": "stream-1",
  "viewer_id": "viewer-1"
}
```

### Dashboard (WebSocket)

| Endpoint | Описание |
|----------|----------|
| `GET /ws/streams/:stream_id/viewers` | Поток обновлений счётчика зрителей |

### Analytics (gRPC)

| RPC | Описание |
|-----|----------|
| `GetViewerCount` | Текущее число зрителей стрима |
| `StreamViewerCounts` | Server-streaming обновлений |

---

## Конфигурация

Основные переменные окружения:

| Переменная | Default | Описание |
|------------|---------|----------|
| `INGESTION_PORT` | `8080` | Порт Ingestion |
| `DASHBOARD_PORT` | `8081` | Порт Dashboard |
| `ANALYTICS_PORT` | `9090` | Порт Analytics gRPC |
| `KAFKA_BROKERS` | `localhost:9092` | Брокеры Kafka |
| `KAFKA_TOPIC` | `viewer-heartbeats` | Топик событий |
| `REDIS_ADDR` | `localhost:6379` | Redis |
| `POSTGRES_DSN` | `postgres://...` | PostgreSQL |
| `VIEWER_TTL` | `15s` | TTL активного зрителя |
| `WORKER_POOL_SIZE` | `16` | Размер worker pool |
| `LOG_LEVEL` | `info` | Уровень логов |

---

## Нагрузочное тестирование

Перед запуском подними стек: `make up`

### Vegeta

```bash
# установка
go install github.com/tsenart/vegeta@latest
export PATH="$(go env GOPATH)/bin:$PATH"

# быстрый прогон
make load-test-quick

# более тяжёлый прогон
make load-test

# отчёт + график latency
make load-test-report
```

Ручной запуск:

```bash
./scripts/load/run-vegeta.sh 500 10s
./scripts/load/run-vegeta.sh 5000 60s
```

**Пример результата (500 RPS, 10s):**

| Метрика | Значение |
|---------|----------|
| Success | 100% |
| Status codes | `202` |
| Latency p99 | ~2 ms |
| Throughput | ~500 RPS |

### k6 (ramp-up по RPS)

Сценарий использует `ramping-arrival-rate` — нагрузка задаётся в **запросах/сек**, как в vegeta.
Не путать с VU: 5000 VU с коротким `sleep` дают десятки тысяч RPS и на локальной машине вызывают `EOF`.

```bash
brew install k6

# локальный прогон (до 2000 RPS)
make load-test-k6-quick

# стресс-прогон (до 5000 RPS, может упираться в Docker/macOS)
make load-test-k6
```

Переопределить URL и потолок RPS:

```bash
INGESTION_URL=http://localhost:8080 K6_MAX_RATE=1500 k6 run scripts/load/k6-heartbeat.js
```

### Интерпретация

| Метрика | Что значит | Цель из ТЗ |
|---------|------------|------------|
| **RPS / http_reqs** | Запросов в секунду на запись | до 100k |
| **p99 latency** | 99% запросов быстрее этого значения | < 50 ms |
| **Success / http_req_failed** | Доля успешных запросов | ~100% |

> **Примечание:** 100k RPS на одной машине обычно недостижимо. Для production нужны несколько инстансов Ingestion, партиции Kafka и горизонтальное масштабирование Analytics.

---

## Roadmap

- [x] Нагрузочное тестирование (vegeta / k6)
- [ ] Prometheus metrics
- [ ] CI/CD pipeline
- [ ] ClickHouse для аналитики больших объёмов

---

<div align="center">

**StreamPulse** · Built with Go

</div>
