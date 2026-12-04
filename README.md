# Паттерн PRODUCER CONSUMER

Сервис для асинхронной проверки доступности списка URL-адресов. Проект реализует паттерн **Transactional Outbox** для гарантированной доставки задач в брокер сообщений и **Transactional Inbox** для защиты от повторной обработки (идемпотентности) на стороне консьюмера.

## 🛠 Технологический стек
*   **Java 23**
*   **Spring Boot** (Web MVC, Data JPA, Data Redis, Scheduling)
*   **PostgreSQL** (основное хранилище задач, событий и результатов проверок)
*   **Redis** (брокер сообщений / очередь задач)
*   **Lombok**
*   **Docker & Docker Compose** (полная контейнеризация приложения и инфраструктуры)

## 🏗 Архитектура и паттерны
Система разделена на продюсера (API + Outbox Relay) и асинхронного консьюмера (Ping Worker), взаимодействующих через очередь в Redis по принципу FIFO (`leftPush` -> `rightPop`):

1.  **Transactional Outbox (`TaskController` & `OutboxRelay`)**:
    *   При создании задачи (`POST /api/v1/task`) запись о задаче (`tasks`) и событие для её обработки (`outbox_events`) сохраняются в одной транзакции (`@Transactional`).
    *   Шедулер `OutboxRelay` запускается каждые **5 секунд** (`@Scheduled(fixedDelay = 5000)`), выбирает события со статусом `QUEUED` и публикует каждый URL в очередь Redis (`task-queue`) в формате `eventId|taskId|url`. После успешной отправки статус события меняется на `PROCESSED` (если Redis недоступен, событие остается в очереди БД и не теряется).
2.  **Асинхронный консьюмер и Transactional Inbox (`PingWorker`)**:
    *   `PingWorker` опрашивает очередь `task-queue` в Redis каждые **2 секунды** (`@Scheduled(fixedDelay = 2000)`).
    *   Для защиты от повторной обработки используется таблица `inbox_events` с составным ключом `messageKey` формата `<eventId>_<url>`. Если запись с таким ключом уже есть в БД, дубль отбрасывается.
3.  **Проверка и сохранение результатов (`HealthCheckService` & `CheckResult`)**:
    *   Воркер выполняет HTTP-пинг URL через `HealthCheckService` и сохраняет результат (HTTP статус-код, флаг доступности, время проверки) в таблицу `check_results` с привязкой к `taskId`.
4.  **Инфраструктура (`docker-compose.yml`)**:
    *   `postgres-db` — база данных PostgreSQL (порт `5433` на хосте -> `5432` в сети Docker).
    *   `redis-broker` — брокер сообщений Redis (порт `6379`).
    *   `app-backend` — Spring Boot приложение (порт `8080`), собираемое из многоэтапного `Dockerfile`.

## 📋 Жизненный цикл задачи (Статусы)
*   `QUEUED` — задача создана и ожидает отправки/обработки.
*   `PROCESSED` — задача успешно обработана.

## 🚀 Запуск проекта

### Вариант 1: Полный запуск через Docker Compose (рекомендуемый)
Поднимает PostgreSQL, Redis и сам бэкенд в единой сети:
```bash
docker compose up -d --build
```

### Вариант 2: Локальный запуск для разработки
1. Поднять только инфраструктуру (PostgreSQL и Redis):
```bash
docker compose up -d postgres-db redis-broker
```
2. Убедиться, что в `src/main/resources/application.properties` настроены локальные порты (`localhost:5433` для PostgreSQL и `localhost:6379` для Redis), и запустить приложение:
```bash
./mvnw spring-boot:run
```

## 🔌 Примеры API запросов

### 1. Создать задачу на проверку URL
```bash
curl -X POST http://localhost:8080/api/v1/task \
  -H "Content-Type: application/json" \
  -d '{"urls":["https://ya.ru","https://google.com"]}'
```
В ответ вернется JSON с присвоенным `task_id` и начальным статусом `QUEUED`.

### 2. Получить статус задачи и результаты проверок
Подставьте полученный `task_id` вместо `{taskId}`:
```bash
curl -X GET http://localhost:8080/api/v1/task/{taskId}
```
Эндпоинт вернет объект задачи (`task`) и список детальных результатов по каждому проверенному сайту (`results`).

