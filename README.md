## Event-driven CQRS Projection Service

Java 21 сервис без фреймворков, который в реальном времени читает поток доменных событий из Kafka и собирает денормализованные read‑модели в PostgreSQL. Предметная область — интернет‑магазин (заказы, товары, статусы). Ключевая идея — **exactly-once** обработка: offset Kafka и обновление проекций фиксируются в одной SQL‑транзакции.

### Основная функциональность

- **Чтение событий из Kafka** (`domain-events`):  
  `OrderCreated`, `ItemAdded`, `StatusChanged`, `OrderCancelled`.
- **Построение проекций в PostgreSQL**:
  - `orders_projection`: агрегированная витрина по заказам.
  - `user_stats`: статистика по пользователям.
- **Exactly-once семантика**:
  - offset'ы хранятся в таблице `consumer_offsets`;
  - обновление проекций и offset'а выполняется в одной транзакции (через `TransactionManager`);
  - при рестарте consumer продолжает с последнего зафиксированного offset'а.
  - битый JSON считается poison pill: логируется и продвигает offset без изменения проекций.
  - повторная доставка событий не должна повторно менять агрегаты, если `timestamp` уже обработан.
- **Интеграционные тесты** (Kafka + PostgreSQL через Testcontainers):
  - проверка полного пайплайна Kafka → PostgreSQL;
  - тесты идемпотентности и корректного восстановления после рестарта.
  - rollback-сценарий: сбой до commit не оставляет ни проекцию, ни offset.

### Технологический стек

- Java 21 (records, sealed interfaces)
- Apache Kafka (kafka-clients 3.x)
- PostgreSQL 16
- HikariCP
- JDBC (чистый SQL)
- Jackson 2.x
- SLF4J + Logback
- JUnit 5 + Testcontainers (Kafka, PostgreSQL)
- Gradle (Kotlin DSL)

### Структура проекта

- `src/main/java/com/eventprojection/event` — модель доменных событий (`DomainEvent`, `OrderCreated`, `ItemAdded`, `StatusChanged`, `OrderCancelled`).
- `src/main/java/com/eventprojection/handler` — обработчики проекций (`OrderProjectionHandler`, `UserStatsHandler`).
- `src/main/java/com/eventprojection/deserializer` — десериализация JSON‑событий (`JacksonEventDeserializer`).
- `src/main/java/com/eventprojection/dispatcher` — диспетчер, маршрутизирующий события по handler'ам и оборачивающий работу в транзакцию.
- `src/main/java/com/eventprojection/consumer` — Kafka consumer loop, rebalance listener, фабрика consumer'а.
- `src/main/java/com/eventprojection/offset` — работа с таблицей `consumer_offsets`.
- `src/main/java/com/eventprojection/transaction` — транзакционный менеджер.
- `src/main/java/com/eventprojection/db` — инициализация схемы БД и создание пула подключений.
- `src/main/resources/db/init.sql` — SQL‑скрипт создания таблиц проекций и offset'ов.
- `src/test/java/...` — unit- и integration‑тесты (полный жизненный цикл заказа, exactly-once и т.д.).

### Запуск локальной инфраструктуры (Kafka + PostgreSQL)

Требуется Docker и docker-compose.

```bash
cd event-projection-service
docker-compose up -d
```

Это поднимет:

- `postgres:16-alpine` — БД `projections` c пользователем `postgres/postgres`;
- `confluentinc/cp-kafka:7.6.0` — Kafka брокер с топиком `domain-events` (3 партиции).

### Сборка и запуск приложения

```bash
./gradlew clean build

# Запуск приложения
./gradlew run
```

Конфигурация читается из переменных окружения (см. `AppConfig`):

- `KAFKA_BOOTSTRAP_SERVERS` — адрес Kafka (по умолчанию `localhost:9092`);
- `KAFKA_TOPIC` — имя топика доменных событий (по умолчанию `domain-events`);
- `KAFKA_GROUP_ID` — идентификатор consumer‑группы;
- `DB_URL` — JDBC URL PostgreSQL (например, `jdbc:postgresql://localhost:5432/projections`);
- `DB_USER`, `DB_PASSWORD` — учётные данные для PostgreSQL;
- `DB_POOL_SIZE` — максимальный размер пула соединений (HikariCP).

### Тесты

Юнит‑тесты:

```bash
./gradlew test
```

Интеграционные тесты (Kafka + PostgreSQL через Testcontainers):

```bash
./gradlew integrationTest
```

### Дальнейшее развитие (план)

В репозитории заложена основа для следующих шагов:

- добавление HTTP read‑only API над `orders_projection` и `user_stats`;
- внедрение retry и circuit breaker (Resilience4j) вокруг работы с БД;
- метрики Micrometer + Prometheus endpoint;
- конкурентная обработка событий с virtual threads;
- механизмы деградации при перегрузке и graceful shutdown.
