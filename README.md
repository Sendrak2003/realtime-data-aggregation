# realtime-data-aggregation

Система реального времени для сбора и агрегации событий просмотра страниц. Producer генерирует события в Kafka, Consumer читает их и записывает в ClickHouse.

## Архитектура

```
Producer (HTTP :8080) → Kafka → Consumer (HTTP :8081) → ClickHouse
```

**Producer** — генератор событий `PageViewEvent` с тремя режимами работы и тремя стратегиями отправки.  
**Consumer** — читает батчами из Kafka, валидирует события, пишет в ClickHouse (raw + DLQ), агрегаты строятся через Materialized Views.

### Таблицы ClickHouse

| Таблица | Описание |
|---|---|
| `page_views_raw` | Сырые события, TTL 30 дней |
| `page_views_agg_minute` | Минутные агрегаты (AggregatingMergeTree) |
| `page_views_agg_hour` | Часовые агрегаты (AggregatingMergeTree) |
| `processing_errors` | DLQ — невалидные события |

## Быстрый старт

```bash
# Поднять всё
docker compose up -d

# Остановить и удалить volumes
docker compose down -v
```

Сервисы будут доступны после прохождения healthcheck'ов (~30 сек).

## Конфигурация

Переменные окружения задаются в `.env` (скопировать из `.env.example`):

| Переменная | По умолчанию | Описание |
|---|---|---|
| `KAFKA_BROKERS` | `localhost:9092` | Адреса брокеров |
| `KAFKA_TOPIC` | `page_views` | Топик |
| `SEND_MODE` | `0` | 0=sync, 1=async, 2=batch |
| `PARTITION_STRATEGY` | `0` | 0=key, 1=round-robin, 2=random |
| `INITIAL_MODE` | `0` | 0=regular, 1=peak, 2=night |
| `INITIAL_RATE` | `5.0` | Events/sec в режиме regular |
| `READ_MODE` | `2` | 0=batch, 1=time, 2=hybrid |
| `BATCH_SIZE` | `1000` | Размер батча (consumer) |
| `CLICKHOUSE_DSN` | — | DSN подключения к ClickHouse |

## Producer API

Swagger UI: http://localhost:8080/swagger/

| Метод | Путь | Описание |
|---|---|---|
| GET | `/health` | Healthcheck |
| GET | `/metrics` | Prometheus метрики |
| POST | `/mode` | Сменить режим генерации |
| POST | `/rate` | Сменить скорость генерации |

### Примеры запросов

```bash
# Режим regular, 10 событий/сек
curl -X POST http://localhost:8080/mode -H "Content-Type: application/json" -d '{"mode":"regular"}'
curl -X POST http://localhost:8080/rate -H "Content-Type: application/json" -d '{"events_per_second":10}'

# Режим peak (burst 100-1000 событий каждые 2 сек)
curl -X POST http://localhost:8080/mode -H "Content-Type: application/json" -d '{"mode":"peak"}'

# Режим night (1 событие / 10 сек)
curl -X POST http://localhost:8080/mode -H "Content-Type: application/json" -d '{"mode":"night"}'
```

## Consumer API

Swagger UI: http://localhost:8081/swagger/

| Метод | Путь | Описание |
|---|---|---|
| GET | `/health` | Healthcheck |
| GET | `/metrics` | Prometheus метрики |

## Проверка данных в ClickHouse

```bash
# Количество сырых событий
docker exec realtime-data-aggregation-clickhouse-1 \
  clickhouse-client --database=analytics \
  --query "SELECT count() FROM page_views_raw"

# Топ страниц по просмотрам
docker exec realtime-data-aggregation-clickhouse-1 \
  clickhouse-client --database=analytics \
  --query "SELECT page_id, sumMerge(view_count) as views FROM page_views_agg_minute GROUP BY page_id ORDER BY views DESC LIMIT 10"

# DLQ — невалидные события
docker exec realtime-data-aggregation-clickhouse-1 \
  clickhouse-client --database=analytics \
  --query "SELECT count(), error_reason FROM processing_errors GROUP BY error_reason"
```

## Разработка

```bash
# Тесты
make test-producer
make test-consumer

# Регенерация Swagger (требует swag: go install github.com/swaggo/swag/cmd/swag@latest)
make swag-producer
make swag-consumer

# Локальная сборка бинарей
make build-producer
make build-consumer
```

## Структура проекта

```
.
├── gw-producer/          # Producer сервис
│   ├── cmd/producer/     # Точка входа
│   ├── internal/
│   │   ├── config/       # Конфигурация
│   │   ├── model/        # PageViewEvent
│   │   └── producer/     # Generator, Sender, Partitioner, API, Metrics
│   └── docs/producer/    # Swagger (сгенерировано)
├── gw-consumer/          # Consumer сервис
│   ├── cmd/consumer/     # Точка входа
│   ├── internal/
│   │   ├── config/       # Конфигурация
│   │   ├── consumer/     # Reader, Processor, Writer, Metrics, Migrations
│   │   ├── model/        # PageViewEvent, FailedMessage
│   │   └── retry/        # Retry с экспоненциальным backoff
│   └── docs/consumer/    # Swagger (сгенерировано)
├── migrations/clickhouse/ # SQL миграции (справочно)
├── docker-compose.yml
├── Makefile
└── .env.example
```
