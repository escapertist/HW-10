# Tasks

## 1. Переподключение потребителя

- [x] 1.1 Добавить в `RabbitTransport` примитив остановки (`threading.Event`) и флаг закрытия, инициализировать их в `__init__`; проверка: `uv run python -c "from src.common.transport.rabbit import RabbitTransport"` без ошибок, существующие тесты транспорта не падают.
- [x] 1.2 Переписать `_consumer_loop` в цикл «соединение → `queue_declare` → `basic_consume` → `start_consuming`», при ошибке AMQP — лог WARNING и пауза с экспоненциальным backoff (1 c → потолок 30 c), успешное подключение сбрасывает задержку; проверка: новый тест «первая попытка падает, вторая успешна» проходит.
- [x] 1.3 Перевести паузу на `self._stop_event.wait(timeout)` и обновить `close()`: взводить событие и завершать цикл без ожидания полной задержки; проверка: тест «`close()` во время backoff завершается за доли секунды».
- [x] 1.4 Дополнить `tests/test_rabbit_transport.py` (фейковый pika) сценариями отказа на старте, обрыва соединения и корректной остановки; проверка: `uv run pytest tests/test_rabbit_transport.py -v` зелёный.

## 2. Healthcheck брокера

- [x] 2.1 Заменить healthcheck RabbitMQ в `docker-compose.yml` на `rabbitmq-diagnostics -q check_port_connectivity`, сохранив `depends_on: condition: service_healthy`; проверка: `docker compose config` показывает новую команду.
- [x] 2.2 Обновить `tests/test_compose.py`, чтобы он утверждал проверку AMQP-порта, а не `ping`; проверка: `uv run pytest tests/test_compose.py -v` зелёный.
- [x] 2.3 Обновить `README.md`: раздел запуска и гарантий объясняет самовосстановление потребителя и проверку готовности порта; проверка: текст соответствует поведению после внедрения.

## 3. Интеграционная проверка

- [x] 3.1 Чистый подъём `docker compose up --build` и немедленный POST задачи дают `202`, затем `DONE` без ручного перезапуска `api`/`worker`; проверка: наблюдаемый результат curl.
- [x] 3.2 `docker compose restart rabbitmq` во время простоя: без ручного рестарта сервисов следующая задача снова доходит до `DONE`; проверка: наблюдаемый результат.
- [x] 3.3 Полный прогон `uv run pytest -v` и `uv run ruff check .`; проверка: всё зелёное.

## Workflow follow-up

- Заархивировать изменение после ревью и синхронизировать delta-спеку `job-delivery` с основной.
