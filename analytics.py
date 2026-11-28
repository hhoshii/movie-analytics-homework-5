import json
import logging
import os
from contextlib import asynccontextmanager, closing
from datetime import UTC, date, datetime, time, timedelta
from threading import Event, Lock, Thread
from time import monotonic, sleep

import boto3
import clickhouse_connect
import psycopg
from botocore.config import Config
from botocore.exceptions import ClientError
from fastapi import FastAPI, HTTPException

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("analytics")
POSTGRES = os.environ["POSTGRES_DSN"]
BUCKET = "movie-analytics"
lock = Lock()

DAILY = """
SELECT count(), uniqExact(user_id),
    sumIf(progress_seconds, event_type = 'VIEW_FINISHED') /
        nullIf(countIf(event_type = 'VIEW_FINISHED'), 0),
    countIf(event_type = 'VIEW_FINISHED') /
        nullIf(countIf(event_type = 'VIEW_STARTED'), 0)
FROM movie_events FINAL
WHERE toDate(timestamp) = {day:Date}
"""

TOP_MOVIES = """
SELECT movie_id, count() AS views
FROM movie_events FINAL
WHERE toDate(timestamp) = {day:Date} AND event_type = 'VIEW_STARTED'
GROUP BY movie_id
ORDER BY views DESC, movie_id ASC
LIMIT 10
"""

RETENTION = """
SELECT count(), sumForEach(arrayMap(
    offset -> toUInt64(has(active_days, addDays({day:Date}, offset))), range(8)
))
FROM
(
    SELECT user_id, groupUniqArray(toDate(timestamp)) AS active_days
    FROM movie_events FINAL
    WHERE event_type = 'VIEW_STARTED' AND toDate(timestamp) <= {today:Date}
    GROUP BY user_id
    HAVING arrayMin(active_days) = {day:Date}
)
"""


def clickhouse():
    return clickhouse_connect.get_client(
        host=os.environ["CLICKHOUSE_HOST"],
        username=os.environ["CLICKHOUSE_USER"],
        password=os.environ["CLICKHOUSE_PASSWORD"],
        connect_timeout=5,
        send_receive_timeout=30,
    )


def today():
    return datetime.now(UTC).date()


def save_postgres(day, rows):
    for attempt in range(3):
        try:
            with psycopg.connect(POSTGRES, connect_timeout=5) as conn, conn.cursor() as cur:
                cur.execute("DELETE FROM daily_metrics WHERE day = %s", (day,))
                cur.executemany(
                    "INSERT INTO daily_metrics VALUES (%s, %s, %s, %s, %s)", rows
                )
            return
        except psycopg.OperationalError:
            log.exception("PostgreSQL write failed for %s, attempt %s", day, attempt + 1)
            if attempt == 2:
                raise
            sleep(2 ** attempt)


def recalculate(day):
    started = monotonic()
    log.info("calculation started for %s", day)
    computed_at = datetime.now(UTC)
    params = {"day": day, "today": computed_at.date()}
    with closing(clickhouse()) as ch:
        processed, dau, watch_time, conversion = ch.query(DAILY, parameters={"day": day}).first_row
        top = ch.query(TOP_MOVIES, parameters={"day": day}).result_rows
        cohort_size, returns = ch.query(RETENTION, parameters=params).first_row
        metrics = [
            ("dau", "", dau),
            ("avg_watch_seconds", "", watch_time),
            ("view_conversion", "", conversion),
            ("cohort_size", "", cohort_size),
        ]
        metrics += [("top_movies", movie, views) for movie, views in top]
        for offset in range(8):
            retention = None
            if cohort_size and day + timedelta(days=offset) <= computed_at.date():
                retention = returns[offset] / cohort_size
            metrics.append(("retention", str(offset), retention))

        rows = [(day, metric, dimension, value, computed_at)
                for metric, dimension, value in metrics]
        # One complete daily snapshot replaces the old partition in a single operation.
        ch.command("TRUNCATE TABLE daily_metrics_stage")
        ch.insert(
            "daily_metrics_stage", rows,
            column_names=["day", "metric", "dimension", "value", "computed_at"],
        )
        ch.command(f"ALTER TABLE daily_metrics REPLACE PARTITION '{day}' FROM daily_metrics_stage")
    save_postgres(day, rows)
    log.info("calculation finished for %s: %s events, %.2f s", day, processed, monotonic() - started)
    return processed


def export(day):
    with psycopg.connect(POSTGRES, connect_timeout=5) as conn:
        metrics = conn.execute(
            """SELECT metric, dimension, value, computed_at FROM daily_metrics
               WHERE day = %s ORDER BY metric, dimension""", (day,)
        ).fetchall()
        if not metrics:
            return None
        body = json.dumps([
            {"date": day.isoformat(), "metric": metric, "dimension": dimension,
             "value": value, "computed_at": computed_at.isoformat()}
            for metric, dimension, value, computed_at in metrics
        ])
        s3 = boto3.client(
            "s3", endpoint_url=os.environ["S3_ENDPOINT"], region_name="us-east-1",
            config=Config(connect_timeout=5, read_timeout=10, s3={"addressing_style": "path"}),
        )
        try:
            s3.head_bucket(Bucket=BUCKET)
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("404", "NoSuchBucket"):
                raise
            s3.create_bucket(Bucket=BUCKET)
        key = f"daily/{day.isoformat()}/aggregates.json"
        s3.put_object(Bucket=BUCKET, Key=key, Body=body.encode(), ContentType="application/json")
        conn.execute(
            """INSERT INTO exports VALUES (%s, now())
               ON CONFLICT (day) DO UPDATE SET exported_at = EXCLUDED.exported_at""", (day,)
        )
    log.info("exported s3://%s/%s", BUCKET, key)
    return f"s3://{BUCKET}/{key}"


def pending_exports(day):
    with psycopg.connect(POSTGRES, connect_timeout=5) as conn:
        rows = conn.execute(
            """SELECT DISTINCT m.day FROM daily_metrics AS m LEFT JOIN exports AS e USING (day)
               WHERE m.day < %s AND (e.day IS NULL OR
                 (e.exported_at < %s AND m.computed_at > e.exported_at))
               ORDER BY m.day""",
            (day, datetime.combine(day, time.min, tzinfo=UTC)),
        ).fetchall()
    return [row[0] for row in rows]


def schedule(stopped):
    interval = float(os.environ.get("AGGREGATION_INTERVAL_SECONDS", "120"))
    while not stopped.is_set():
        day = today()
        for offset in range(9):
            if stopped.is_set():
                return
            target = day - timedelta(days=offset)
            try:
                with lock:
                    recalculate(target)
            except Exception:
                log.exception("scheduled calculation failed for %s", target)
        try:
            for target in pending_exports(day):
                if stopped.is_set():
                    return
                try:
                    with lock:
                        export(target)
                except Exception:
                    log.exception("scheduled export failed for %s", target)
        except psycopg.Error:
            log.exception("could not list days for export")
        stopped.wait(interval)


@asynccontextmanager
async def lifespan(_app):
    stopped = Event()
    worker = Thread(target=schedule, args=(stopped,), daemon=True)
    worker.start()
    try:
        yield
    finally:
        stopped.set()
        worker.join(timeout=5)


app = FastAPI(lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/recalculate/{day}")
def recalculate_day(day: date):
    if not date(1970, 1, 1) <= day <= today():
        raise HTTPException(422, "Date must be between 1970-01-01 and today (UTC)")
    try:
        with lock:
            return {"date": day, "events": recalculate(day)}
    except Exception as exc:
        log.exception("manual calculation failed for %s", day)
        raise HTTPException(503, "Calculation failed") from exc


@app.post("/export/{day}")
def export_day(day: date):
    try:
        with lock:
            location = export(day)
    except Exception as exc:
        log.exception("manual export failed for %s", day)
        raise HTTPException(503, "Export failed") from exc
    if location is None:
        raise HTTPException(404, "No metrics for this date")
    return {"uri": location}
