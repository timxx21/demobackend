# Асинхронный сервис проверки доступности URL (Producer-Consumer)

Сервис для параллельной асинхронной проверки доступности списка URL-адресов. Проект реализует паттерны **Transactional Outbox**, **Transactional Inbox**, **Retry с очисткой идемпотентности**, **Dead Letter Queue (DLQ)** и **пессимистичные блокировки** для защиты от гонки потоков.

## 🛠 Технологический стек
* **Java 23** (`CompletableFuture`, `ExecutorService`, `java.net.http.HttpClient`)
* **Spring Boot** (Web MVC, Data JPA, Data Redis, Scheduling, Async)
* **PostgreSQL 15** (основное хранилище задач, событий Outbox/Inbox и результатов проверок)
* **Redis 7** (брокер сообщений: рабочая очередь `task-queue` и очередь мертвых писем `task-queue-dlq`)
* **Lombok**
* **Docker & Docker Compose** (контейнеризация приложения и инфраструктуры)

---

## 🏗 Архитектура и паттерны

Система разделена на продюсера (`TaskController` + `OutboxRelay`) и многопоточного консьюмера (`PingWorker` + `TaskCompletionService`), взаимодействующих через Redis по принципу FIFO (`leftPush` -> `rightPop`):

1. **Transactional Outbox (`TaskController` & `OutboxRelay`)**:
   * При создании задачи (`POST /api/v1/task`) запись о задаче (`tasks`) и событие (`outbox_events`) сохраняются в одной транзакции (`@Transactional`).
   * Шедулер `OutboxRelay` каждые **5 секунд** (`@Scheduled(fixedDelay = 5000)`) выбирает события со статусом `QUEUED` и публикует каждый URL в очередь Redis (`task-queue`) в формате `eventId|taskId|index|url|retryCount` (начальное значение `retryCount = 0`).
   * Порядковый индекс элемента (`index`) позволяет корректно обрабатывать даже дублирующиеся URL в рамках одной задачи, отличая их от сетевых дублей брокера.
   * После успешной публикации статус события меняется на `PROCESSED`. Если Redis недоступен, событие остается в БД и не теряется.

2. **Двухуровневая асинхронность (`PingWorker`)**:
   * **Уровень 1 (Очередь задач)**: Шедулер каждые **2 секунды** (`@Scheduled(fixedDelay = 2000)`) вычитывает пачку до 10 сообщений из `task-queue` и передает их в пул воркеров `workerPool` (5 потоков).
   * **Уровень 2 (Сетевые запросы)**: Каждый HTTP-пинг (`HealthCheckService`) выполняется неблокирующе через `CompletableFuture.supplyAsync(..., networkPool)` в отдельном сетевом пуле (10 потоков), чтобы таймауты медленных сайтов не тормозили разбор очереди.

3. **Transactional Inbox и механизм Retry (`PingWorker`)**:
   * Перед выполнением пинга воркер регистрирует уникальный ключ `<eventId>_<index>_<url>` в таблице `inbox_events`. Повторно доставленные брокером сообщения автоматически отбрасываются.
   * При сетевой ошибке или таймауте (`statusCode == 0`) запускается механизм повторных попыток (до **3 попыток**):
     * Ключ удаляется из `inbox_events`, чтобы следующая попытка не была отброшена как дубль.
     * Сообщение возвращается в `task-queue` с увеличенным счетчиком `retryCount + 1`.

4. **Dead Letter Queue (`task-queue-dlq`) и закрытие задачи (`TaskCompletionService`)**:
   * Если URL не ответил после **3 попыток**, сообщение перемещается в отдельную очередь **`task-queue-dlq`**, а в таблицу `check_results` записывается финальный результат (`statusCode = 0`, `isAvailable = false`, `retryCount = 3`, `errorMessage`).
   * Сохранение результатов и проверка завершения всей задачи вынесены в отдельный транзакционный сервис `TaskCompletionService`.
   * Для защиты от гонки потоков (race condition) при одновременном завершении нескольких URL одной задачи используется пессимистичная блокировка БД (`@Lock(LockModeType.PESSIMISTIC_WRITE)` / `SELECT ... FOR UPDATE`).

---

## 📋 Жизненный цикл задачи (Статусы)
* `QUEUED` — задача создана и находится в обработке.
* `COMPLETED` — все URL из задачи проверены (включая те, что исчерпали лимит ретраев и ушли в DLQ).

---

## 🚀 Запуск проекта

### Вариант 1: Полный запуск через Docker Compose (рекомендуемый)
Поднимает PostgreSQL, Redis и Spring Boot приложение в единой сети:
```bash
docker compose up -d --build
```

### Вариант 2: Локальный запуск для разработки
1. Поднять только инфраструктуру (PostgreSQL и Redis):
```bash
docker compose up -d postgres-db redis-broker
```
2. Запустить приложение локально (подключается к `localhost:5433` и `localhost:6379`):
```bash
./mvnw spring-boot:run
```

---

## 🔌 Примеры API запросов

### 1. Создать базовую задачу на проверку URL
Пример с двумя рабочими сайтами и одним заведомо недоступным (для проверки ретраев и DLQ):
```bash
curl -s -X POST http://localhost:8080/api/v1/task \
  -H "Content-Type: application/json" \
  -d '{
    "urls": [
      "https://ya.ru",
      "https://google.com",
      "https://non-existent-domain-12345.ru"
    ]
  }'
```
В ответ вернется JSON с присвоенным `task_id` и начальным статусом `QUEUED`.

### 2. Получить статус задачи и детальные результаты проверок
Подставьте полученный `task_id` вместо `{taskId}`:
```bash
curl -s http://localhost:8080/api/v1/task/{taskId}
```

### 3. Стресс-тест на 25 URL (проверка пулов потоков, дубликатов URL и DLQ)
Отправляет пачку из 20 рабочих сайтов (включая повторяющийся URL) и 5 недоступных доменов:
```bash
curl -s -X POST http://localhost:8080/api/v1/task \
  -H "Content-Type: application/json" \
  -d '{
    "urls": [
      "https://ya.ru",
      "https://google.com",
      "https://github.com",
      "https://stackoverflow.com",
      "https://wikipedia.org",
      "https://habr.com",
      "https://vk.com",
      "https://mail.ru",
      "https://ozon.ru",
      "https://wildberries.ru",
      "https://rbc.ru",
      "https://kinopoisk.ru",
      "https://dzen.ru",
      "https://rutube.ru",
      "https://gosuslugi.ru",
      "https://sberbank.ru",
      "https://tbank.ru",
      "https://cloudflare.com",
      "https://httpbin.org",
      "https://httpbin.org",
      "https://dead-site-test-11111.ru",
      "https://dead-site-test-22222.ru",
      "https://dead-site-test-33333.ru",
      "https://dead-site-test-44444.ru",
      "https://dead-site-test-55555.ru"
    ]
  }'
```

### 4. Залп из 5 параллельных задач (проверка конкурентной нагрузки)
```bash
for i in {1..5}; do
  curl -s -X POST http://localhost:8080/api/v1/task \
    -H "Content-Type: application/json" \
    -d "{
      \"urls\": [
        \"https://ya.ru\",
        \"https://google.com\",
        \"https://github.com\",
        \"https://httpbin.org\",
        \"https://dead-site-stress-$i.ru\"
      ]
    }" &
done
wait
```

---

## 🔍 Инспекция БД и очередей (Демонстрация работы паттернов)

### 1. Сводный отчет по задачам, ретраям и скорости выполнения (PostgreSQL)
Показывает статус каждой задачи, количество успешных/упавших сайтов, суммарное число попыток и общее время выполнения пачки в секундах:
```bash
docker compose exec postgres-db psql -U admin -d health_checker -c "
SELECT 
    t.task_id,
    t.status,
    t.urls_count AS planned,
    COUNT(c.id) AS processed,
    COUNT(c.id) FILTER (WHERE c.is_available = true) AS ok_count,
    COUNT(c.id) FILTER (WHERE c.is_available = false) AS fail_count,
    COALESCE(SUM(c.retry_count), 0) AS total_attempts,
    ROUND(EXTRACT(EPOCH FROM (MAX(c.checked_at) - MIN(c.checked_at)))::numeric, 2) AS duration_sec
FROM tasks t
LEFT JOIN check_results c ON t.task_id = c.task_id
GROUP BY t.task_id, t.status, t.urls_count;"
```

### 2. Проверка таблиц Outbox, Inbox и результатов
```bash
# События продюсера (Outbox)
docker compose exec postgres-db psql -U admin -d health_checker -c "SELECT id, task_id, status, urls FROM outbox_events;"

# Ключи дедупликации (Inbox)
docker compose exec postgres-db psql -U admin -d health_checker -c "SELECT message_key, processed_at FROM inbox_events ORDER BY processed_at;"

# Детальные результаты проверок
docker compose exec postgres-db psql -U admin -d health_checker -c "SELECT task_id, url, status_code, is_available, retry_count, error_message FROM check_results ORDER BY checked_at;"
```

### 3. Проверка очередей Redis (`task-queue` и `task-queue-dlq`)
```bash
# Сообщения в основной очереди
docker compose exec redis-broker redis-cli LRANGE task-queue 0 -1

# Сообщения, попавшие в Dead Letter Queue после 3 неудачных попыток
docker compose exec redis-broker redis-cli LRANGE task-queue-dlq 0 -1
```

### 4. Демонстрация защиты от дублей (Transactional Inbox)
Подбрасывает в Redis копию уже обработанного сообщения из `inbox_events` — воркер распознает дубль и не создаст лишнюю запись в `check_results`:
```bash
docker compose exec redis-broker redis-cli LPUSH task-queue "$(docker compose exec -T postgres-db psql -U admin -d health_checker -t -A -c "SELECT replace(message_key, '_', '|') || '|0' FROM inbox_events LIMIT 1;")"
```

### 5. Полный перезапуск сообщения из DLQ обратно в работу
Достает одно сообщение из `task-queue-dlq`, сбрасывает счетчик попыток на `0`, возвращает в `task-queue` и очищает запись из `inbox_events`, чтобы `PingWorker` заново взял его в работу через 2 секунды:
```bash
MSG=$(docker compose exec -T redis-broker redis-cli EVAL "
local msg = redis.call('RPOP', 'task-queue-dlq')
if msg then
    local reset_msg = string.gsub(msg, '|%d+$', '|0')
    redis.call('LPUSH', 'task-queue', reset_msg)
    return reset_msg
end
return ''
" 0)

if [ -n "$MSG" ]; then
    EVENT_ID=$(echo "$MSG" | cut -d'|' -f1)
    ITEM_IDX=$(echo "$MSG" | cut -d'|' -f3)
    URL=$(echo "$MSG" | cut -d'|' -f4)
    docker compose exec -T postgres-db psql -U admin -d health_checker -c "DELETE FROM inbox_events WHERE message_key = '${EVENT_ID}_${ITEM_IDX}_${URL}';"
    echo "Перезапущено: $MSG"
else
    echo "DLQ пуста"
fi
```

### 6. Мониторинг активных пессимистичных блокировок (`PESSIMISTIC_WRITE`)
Полезно запускать во время залпа из 5 параллельных задач, чтобы увидеть блокировки уровня строк на таблице `tasks`:
```bash
docker compose exec postgres-db psql -U admin -d health_checker -c "
SELECT relation::regclass AS table_name, mode, granted, count(*) 
FROM pg_locks 
WHERE relation = 'tasks'::regclass 
GROUP BY relation, mode, granted;"
```
