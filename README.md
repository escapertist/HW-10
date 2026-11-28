# Асинхронная обработка задач через очереди

Сервис **A** принимает задачу по HTTP и сразу отвечает `202`, сервис **B** забирает её из очереди, «медленно» обрабатывает и публикует факт завершения. Результат тоже приходит через брокера. Контракт между сервисами — очереди `tasks` и `results`.

## Как устроено

```
        POST /jobs                    consume(tasks)
клиент ------------> [A: API] ----> [RabbitMQ] ----> [B: worker]
   ^                   |           tasks/results          |
   |  202 + id         |   consume(results)               | publish(JobCompleted)
   +--- GET /jobs/{id} +<---------------------------------+
```

- **A** — FastAPI, состояние задач в памяти, слушает `results`.
- **B** — слушает `tasks`, спит 2–3 с, публикует `JobCompleted` в `results`.
- Очереди `durable`, сообщения `persistent`, публикация в default exchange по имени очереди.

## Контракт

`tasks`:
```json
{"id": "e4ce36ef-5320-457d-b358-87e6a36be5ea", "topic": "Починить квартальный отчёт"}
```

`results`:
```json
{"job_id": "e4ce36ef-5320-457d-b358-87e6a36be5ea", "result": {"echo": "Починить квартальный отчёт", "characters": 26, "duration_ms": 2922}, "completedAt": "2026-11-27T16:04:03.692Z"}
```

## Запуск

```bash
docker compose up --build
```

Три контейнера: `rabbitmq` (AMQP 5672 + UI 15672), `api` (8000), `worker`. Сервисы стартуют после готовности AMQP-порта брокера, а потребители сами переподключаются при обрыве — рестарт RabbitMQ не требует перезапуска сервисов.

Остановить: `docker compose down`, вместе с данными брокера — `docker compose down -v`.

## Проверка

Стек запущен. Две команды; `id` из ответа первой подставляется во вторую.

**1. Приём задачи** — сразу `202`:

```bash
curl -s -X POST http://localhost:8000/jobs \
  -H 'Content-Type: application/json' \
  -d '{"topic": "fix report"}'
```

Ожидаемо: `{"id":"…","status":"ACCEPTED"}` — скопируйте `id`.

**2. Статус задачи** — замените `JOB_ID` на скопированный `id`:

```bash
curl -s http://localhost:8000/jobs/JOB_ID
```

Сразу после приёма — `"status":"ACCEPTED"`; повторите команду через ~3 секунды — `"status":"DONE"` с `result`.

Тема — ASCII (`fix report`), чтобы не зависеть от кодировки оболочки. Для кириллицы положите тело в UTF-8-файл `body.json` и отправьте `-d @body.json`. В PowerShell `-d` портит кавычки — там тоже тело из файла: `--data-binary "@body.json"`.

Где смотреть: очереди и соединения — http://localhost:15672 (`app`/`app`), логи — `docker compose logs -f worker`.

## Гарантии

- `202` отдаётся **после** успешной публикации в `tasks`; ошибка публикации — `503` без id. Обработка асинхронна.
- ack — только после обработки и публикации события; падение B возвращает сообщение в `tasks` (at-least-once, задача может выполниться дважды).
- Дубли безопасны: `job_id` известен заранее, терминальный `DONE` не перезаписывается.
- Потребители переподключаются с backoff (1→30 с), поэтому старт до готовности брокера и его рестарт не убивают обработку.

## Без Docker (dev)

Внутрипроцессная очередь `loopback`: оба сервиса в одном процессе, без RabbitMQ.

```bash
export UV_CACHE_DIR="$PWD/.uv-cache"   # PowerShell: $env:UV_CACHE_DIR = "$PWD\.uv-cache"
uv sync
uv run python -m src.dev.local
```

Готово, когда в логе: `dev profile ready: http://127.0.0.1:8000 (transport=loopback)`. Запрос для проверки — тот же блок «Проверка».

**`loopback` не даёт гарантий доставки**: упавший обработчик теряет сообщение. At-least-once — только с брокером.

## Ограничения

- Состояние A — в памяти: рестарт теряет принятые задачи (`404`). БД по условию задачи нет.
- Один обработчик, задачи обрабатываются последовательно; задержка — `PROCESSING_DELAY_MIN` / `_MAX`.
- Нет DLQ, приоритетов, отмены и ретраев обработки задачи.

## Разработка

```bash
uv run pytest -v     # offline, без сети и брокера
uv run ruff check .
```

Настройки читаются из env кэшированными геттерами (`src/common/config.py`):

| Переменная | По умолчанию | Смысл |
|---|---|---|
| `TRANSPORT` | `rabbitmq` | `rabbitmq` \| `loopback` |
| `AMQP_URL` | `amqp://guest:guest@localhost:5672/%2F` | адрес брокера |
| `TASKS_QUEUE` / `RESULTS_QUEUE` | `tasks` / `results` | имена очередей |
| `PROCESSING_DELAY_MIN` / `_MAX` | `2` / `3` | задержка заглушки, с |
| `API_HOST` / `API_PORT` | `0.0.0.0` / `8000` | адрес API |

```
src/common/transport/   шов publish/consume/ack: rabbitmq и loopback
src/common/messages.py  контракты сообщений
src/api/                A: FastAPI, состояние в памяти, консьюмер results
src/worker/             B: консьюмер tasks, медленная обработка
src/dev/local.py        оба сервиса в одном процессе (loopback)
tests/                  pytest, offline-фейки
```
