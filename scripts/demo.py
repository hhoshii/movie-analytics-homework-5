#!/usr/bin/env python3
"""Run a small viewing scenario against the running Compose stack."""

import json
import sys
from datetime import date, datetime, time, timedelta, timezone
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4


PRODUCER = "http://127.0.0.1:8080"
ANALYTICS = "http://127.0.0.1:8081"
FIRST_DAY = date(2024, 4, 1)
SECOND_DAY = FIRST_DAY + timedelta(days=1)


def request(method, url, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = Request(url, method=method, data=data, headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=20) as response:
            return json.load(response)
    except HTTPError as exc:
        detail = exc.read().decode(errors="replace")
        raise RuntimeError(f"{method} {url}: HTTP {exc.code} {detail}") from exc


def recalculate(day):
    return request("POST", f"{ANALYTICS}/recalculate/{day}")["events"]


def send(day, user, movie, event_type, progress):
    timestamp = datetime.combine(day, time(12), timezone.utc) + timedelta(seconds=progress)
    event = request("POST", f"{PRODUCER}/events", {
        "user_id": user,
        "movie_id": movie,
        "event_type": event_type,
        "timestamp": timestamp.isoformat(),
        "device_type": "DESKTOP",
        "session_id": f"{user}-{day}",
        "progress_seconds": progress,
    })
    print(f"  {day}  {event_type:<13} {user}  {event['event_id']}", flush=True)


def wait_for_events(day, before, added):
    deadline = monotonic() + 45
    while True:
        count = recalculate(day)
        if count >= before + added:
            return count
        if monotonic() >= deadline:
            raise RuntimeError(f"{day}: ClickHouse содержит {count} событий, ожидалось хотя бы {before + added}")
        sleep(1)


def main():
    request("GET", f"{PRODUCER}/health")
    request("GET", f"{ANALYTICS}/health")

    before = {day: recalculate(day) for day in (FIRST_DAY, SECOND_DAY)}
    run_id = uuid4().hex[:8]
    first_viewer = f"demo-{run_id}-1"
    second_viewer = f"demo-{run_id}-2"
    movie = "demo-film"

    print("1. Отправляем просмотры через HTTP в Kafka", flush=True)
    send(FIRST_DAY, first_viewer, movie, "VIEW_STARTED", 0)
    send(FIRST_DAY, second_viewer, movie, "VIEW_STARTED", 0)
    send(FIRST_DAY, first_viewer, movie, "VIEW_FINISHED", 120)
    send(SECOND_DAY, first_viewer, movie, "VIEW_STARTED", 0)
    send(SECOND_DAY, first_viewer, movie, "VIEW_FINISHED", 180)

    print("2. Ждём события в ClickHouse и пересчитываем метрики", flush=True)
    for day, added in ((FIRST_DAY, 3), (SECOND_DAY, 2)):
        count = wait_for_events(day, before[day], added)
        print(f"  {day}: событий в ClickHouse {before[day]} → {count}. Метрики записаны в PostgreSQL.")

    print("3. Экспортируем метрики из PostgreSQL в S3", flush=True)
    for day in (FIRST_DAY, SECOND_DAY):
        result = request("POST", f"{ANALYTICS}/export/{day}")
        print(f"  {result['uri']}")

    start = int(datetime.combine(FIRST_DAY, time(), timezone.utc).timestamp() * 1000)
    end = start + 2 * 86_400_000
    print(f"Grafana: http://localhost:3000/d/movie-analytics/online-cinema-analytics?from={start}&to={end}")
    print("В этом сценарии в первый день пришли двое, а на следующий вернулся один. Ожидаемый D1 — 50%.")


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError) as exc:
        sys.exit(f"Демо остановилось: {exc}")
