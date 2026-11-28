#!/usr/bin/env python3
"""Show one complete viewing scenario on the running Compose stack."""

import json
import os
import subprocess
import sys
from contextlib import closing
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4


PRODUCER = "http://producer:8080"
ANALYTICS = "http://127.0.0.1:8081"


def request(method, url, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=25) as response:
            return response.status, json.load(response)
    except HTTPError as exc:
        detail = exc.read().decode(errors="replace")
        raise RuntimeError(f"{method} {url}: HTTP {exc.code} {detail}") from exc


def choose_days(ch):
    end = datetime.now(UTC).date() - timedelta(days=30)
    start = end - timedelta(days=59)
    occupied = {row[0] for row in ch.query(
        "SELECT DISTINCT toDate(timestamp) FROM movie_events "
        "WHERE toDate(timestamp) BETWEEN {start:Date} AND {end:Date}",
        parameters={"start": start, "end": end},
    ).result_rows}
    for offset in range(0, 60, 2):
        second = end - timedelta(days=offset)
        first = second - timedelta(days=1)
        if first not in occupied and second not in occupied:
            return first, second
    raise RuntimeError("Не нашлось двух свободных дней для демонстрации")


def send_events(days, viewers, movie):
    first, second = days
    a, b = viewers
    scenario = [
        (first, a, "VIEW_STARTED", 0),
        (first, b, "VIEW_STARTED", 5),
        (first, a, "VIEW_FINISHED", 120),
        (second, a, "VIEW_STARTED", 0),
        (second, a, "VIEW_FINISHED", 180),
    ]
    ids = []
    for day, user, kind, seconds in scenario:
        timestamp = datetime.combine(day, time(12), UTC) + timedelta(seconds=seconds)
        status, data = request("POST", f"{PRODUCER}/events", {
            "user_id": user,
            "movie_id": movie,
            "event_type": kind,
            "timestamp": timestamp.isoformat(),
            "device_type": "DESKTOP",
            "session_id": f"{user}-{day}",
            "progress_seconds": seconds if kind == "VIEW_FINISHED" else 0,
        })
        event_id = data["event_id"]
        ids.append(event_id)
        print(f"  HTTP {status}  {day}  {user}  {kind:<13}  {event_id[:8]}")
    return ids


def wait_for_events(ch, days, ids):
    deadline = monotonic() + 45
    while True:
        rows = ch.query(
            """SELECT timestamp, user_id, event_type, progress_seconds, toString(event_id)
               FROM movie_events FINAL
               WHERE toDate(timestamp) BETWEEN {start:Date} AND {end:Date}
                 AND has({ids:Array(String)}, toString(event_id))
               ORDER BY timestamp, user_id""",
            parameters={"start": days[0], "end": days[1], "ids": ids},
        ).result_rows
        if {row[4] for row in rows} == set(ids):
            return rows
        if monotonic() >= deadline:
            raise RuntimeError(f"В ClickHouse пришло {len(rows)} из {len(ids)} событий")
        sleep(1)


def show_export(s3, bucket, day, metrics):
    _, result = request("POST", f"{ANALYTICS}/export/{day}")
    key = f"daily/{day}/aggregates.json"
    with closing(s3.get_object(Bucket=bucket, Key=key)["Body"]) as body:
        rows = json.load(body)
    actual = {(row["metric"], row["dimension"]): row["value"] for row in rows}
    if actual != metrics or any(row["date"] != day.isoformat() for row in rows):
        raise RuntimeError(f"S3: данные за {day} отличаются от PostgreSQL")
    print(f"  {result['uri']} · скачано {len(rows)} строк · совпадает с PostgreSQL")
    sample = next(row for row in rows if row["metric"] == "view_conversion")
    print(f"  Пример из JSON: {json.dumps(sample, ensure_ascii=False)}")


def run_demo():
    import boto3
    import psycopg
    from analytics import BUCKET, POSTGRES, clickhouse
    from botocore.config import Config

    print("Проверяем доступ к ClickHouse…")
    try:
        client = clickhouse()
    except Exception as exc:
        raise RuntimeError(f"ClickHouse недоступен: {exc}") from exc

    with closing(client) as ch:
        days = choose_days(ch)
        tag = uuid4().hex[:8]
        viewers = (f"demo-{tag}-A", f"demo-{tag}-B")
        movie = f"demo-film-{tag}"
        print(f"\n1. Публикуем через HTTP → Kafka. Фильм: {movie}")
        ids = send_events(days, viewers, movie)

        print("\n2. Читаем в ClickHouse те же события по их ID (UTC)")
        for timestamp, user, kind, seconds, event_id in wait_for_events(ch, days, ids):
            print(f"  {timestamp:%Y-%m-%d %H:%M:%S}  {user}  {kind:<13}  {seconds:>3} с  {event_id[:8]}")

    print("\n3. Пересчитываем и читаем метрики из PostgreSQL")
    for day in days:
        request("POST", f"{ANALYTICS}/recalculate/{day}")
    metrics_by_day = {}
    with psycopg.connect(POSTGRES, connect_timeout=5) as conn:
        for day in days:
            rows = conn.execute(
                "SELECT metric, dimension, value FROM daily_metrics WHERE day = %s", (day,)
            ).fetchall()
            if not rows:
                raise RuntimeError(f"PostgreSQL: нет метрик за {day}")
            metrics_by_day[day] = {(name, dimension): value for name, dimension, value in rows}

    print(f"  {'Метрика':<25} {str(days[0]):>12} {str(days[1]):>12}")
    columns = [
        ("Уникальные зрители", ("dau", ""), "g"),
        ("Запуски фильма", ("top_movies", movie), "g"),
        ("Среднее время, с", ("avg_watch_seconds", ""), "g"),
        ("Конверсия досмотра", ("view_conversion", ""), ".0%"),
        ("Retention D1", ("retention", "1"), ".0%"),
    ]
    for label, key, style in columns:
        values = [metrics_by_day[day].get(key) for day in days]
        left, right = ["—" if value is None else format(value, style) for value in values]
        print(f"  {label:<25} {left:>12} {right:>12}")

    print("\n4. Экспортируем в S3 и скачиваем JSON для сверки")
    s3 = boto3.client(
        "s3", endpoint_url=os.environ["S3_ENDPOINT"], region_name="us-east-1",
        config=Config(connect_timeout=5, read_timeout=10, s3={"addressing_style": "path"}),
    )
    for day in days:
        show_export(s3, BUCKET, day, metrics_by_day[day])

    start = int(datetime.combine(days[0], time(), UTC).timestamp() * 1000)
    end = start + 2 * 86_400_000
    print(f"\nGrafana: http://localhost:3000/d/movie-analytics/online-cinema-analytics?from={start}&to={end}")


if __name__ == "__main__":
    if sys.argv[1:] == ["--inside-compose"]:
        try:
            run_demo()
        except Exception as exc:
            sys.exit(f"Демо остановилось: {exc}")
    else:
        try:
            result = subprocess.run(
                ["docker", "compose", "exec", "-T", "analytics", "python", "-u", "-", "--inside-compose"],
                input=Path(__file__).read_bytes(),
            )
        except OSError as exc:
            sys.exit(f"Не удалось запустить Docker Compose: {exc}")
        sys.exit(result.returncode)
