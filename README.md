# Online Cinema · ДЗ №5

Продюсер принимает события по HTTP и отправляет Avro в Kafka. ClickHouse забирает их через Kafka Engine и сохраняет в MergeTree. Отдельный сервис считает метрики, обновляет ClickHouse и PostgreSQL и выгружает JSON из PostgreSQL в S3.

## Запуск

~~~sh
docker compose up --build -d --wait
~~~

Генератор включён по умолчанию. Он отправляет сессии с поиском, началом просмотра, паузой, продолжением, завершением и лайком. Для демонстрации retention часть сессий получает даты за последние 10 дней. Чтобы выключить генератор, запустите Compose с `GENERATE_EVENTS=false`. Интервал генерации задаёт `GENERATOR_INTERVAL_SECONDS`, интервал пересчёта — `AGGREGATION_INTERVAL_SECONDS`.

- Producer API: [localhost:8080/docs](http://localhost:8080/docs)
- Grafana: [Online Cinema Analytics](http://localhost:3000/d/movie-analytics), вход `admin` / `admin`.
- S3-консоль: [localhost:9001](http://localhost:9001), вход `movieadmin` / `movie-local`.

~~~sh
day=$(date -u +%F)
curl -sS -X POST "http://localhost:8081/recalculate/$day"
curl -sS -X POST "http://localhost:8081/export/$day"
~~~

## Kafka и метрики

Топик `movie-events` имеет три партиции, три реплики и `min.insync.replicas=1`. Ключ — `user_id`, поэтому Kafka сохраняет порядок публикации событий одного пользователя внутри одной партиции. Продюсер ждёт подтверждения `acks=all`, а временные сбои обрабатывает клиент Kafka с экспоненциальной задержкой. При первом запуске `kafka-init` регистрирует Avro-схему под `movie-events-value` версии 1 и пишет её ID и версию в лог.

В ClickHouse raw-события разбиты по месяцам. Ключ сортировки начинается с даты, поэтому дневные запросы ограничивают чтение. Повторная доставка того же события учитывается один раз в агрегатах благодаря `ReplacingMergeTree` и `FINAL`.

Дни считаются по UTC. DAU учитывает пользователей с любым событием. Топ фильмов строится по `VIEW_STARTED`, среднее время — по `progress_seconds` у `VIEW_FINISHED`. Конверсия — отношение числа завершений к числу стартов за день. Для retention пользователь входит в когорту в день своего первого `VIEW_STARTED`. Для каждого Day 0–7 считаем долю когорты, которая начала просмотр в соответствующий день. Для будущих дней, пустых когорт и деления на ноль хранится `NULL`.

Планировщик пересчитывает текущий день и предыдущие восемь дней, чтобы обновлять ещё созревающие когорты. Повторный запуск заменяет снимок для даты в ClickHouse и обновляет записи за дату одной транзакцией в PostgreSQL. Плановый экспорт выгружает прошедшие дни, повторяет неудачные выгрузки на следующем цикле и обновляет тот же S3-объект `s3://movie-analytics/daily/YYYY-MM-DD/aggregates.json`. Ручной пересчёт и экспорт принимают конкретную дату.

## Проверка

~~~sh
docker compose --profile test run --build --rm pipeline-test
~~~

Тест поднимает зависимости, проверяет отклонение события с неизвестным типом, отправляет валидное событие через HTTP и сравнивает все поля с записью в ClickHouse. Для каждого запуска создаётся новый UUID. Тест использует отдельную историческую дату, чтобы не менять демонстрационные метрики.

Проверка топика после запуска:

~~~sh
docker compose exec kafka2 kafka-topics --bootstrap-server kafka2:9092 --describe --topic movie-events
docker compose stop kafka1
docker compose --profile test run --no-deps --rm pipeline-test
docker compose start kafka1
~~~
