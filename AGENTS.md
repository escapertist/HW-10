# AGENTS.md

## Роль
Python-разработчик. Кратко, по делу. Пользователю — по-русски.

## Язык
- Код, идентификаторы, docstrings, комментарии, логи — English.
- `README.md` — русский.

## Задание
Два сервиса + RabbitMQ. Контракт — очереди, не вызовы. Стек: FastAPI + pika.

- **A (API)**: `POST /jobs` — задача (свободная тема) → публикует в `tasks` → сразу `202` + `{"id": ..., "status": "ACCEPTED"}`. `GET /jobs/{id}` — статус/результат. Состояние в памяти, БД нет. Слушает `results`.
- **B (worker)**: слушает `tasks`, заглушка 2–3 сек + лог, публикует `JobCompleted(id, result, completedAt)` в `results`.
- `GET /jobs/{id}` после события → `DONE` + результат.

## Layout
src/api/ # A: FastAPI, in-memory store, consumer results
src/worker/ # B: consumer tasks, publish results
tests/ # pytest, offline-фейки
docker-compose.yml
README.md


## Стек
Python `>=3.11`, `uv`, FastAPI + Uvicorn, `pika`. RabbitMQ: `tasks`, `results`, UI `:15672`. Настройки из env через кэшированные геттеры.

## Команды
- Тесты: `uv run pytest -v`
- Линт: `uv run ruff check .`

## Гарантии (в README и коде)
- `202` — задача принята брокером, обработка асинхронна.
- `manual ack` после обработки; падение B → сообщение возвращается в очередь (at-least-once).
- Дубли: idempotency по `job_id` в памяти A, терминальный статус не перезаписывается.

## Стиль
Явное > неявное, простое > сложное, ошибки не глотать. Аннотировать публичные функции: `str | None`.

## Архитектура
Только это задание, других фич нет. Большой рефактор — спроси пользователя.