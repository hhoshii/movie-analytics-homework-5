import io
import json
import logging
import os
import random
import struct
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, timedelta
from threading import Event, Lock, Thread
from typing import Annotated, Literal
from uuid import UUID, uuid4

import requests
from confluent_kafka import KafkaException, Producer
from fastapi import FastAPI, HTTPException
from fastavro import parse_schema, schemaless_writer, validate
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from bootstrap import BROKERS, REGISTRY, SCHEMA, SUBJECT, TOPIC

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("producer")
schema = parse_schema(json.loads(SCHEMA))


class MovieEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid4)
    user_id: Annotated[str, Field(min_length=1)]
    movie_id: Annotated[str, Field(min_length=1)]
    event_type: Literal["VIEW_STARTED", "VIEW_FINISHED", "VIEW_PAUSED", "VIEW_RESUMED", "LIKED", "SEARCHED"]
    timestamp: AwareDatetime
    device_type: Literal["MOBILE", "DESKTOP", "TV", "TABLET"]
    session_id: Annotated[str, Field(min_length=1)]
    progress_seconds: Annotated[int, Field(strict=True, ge=0, le=2147483647)]

    @field_validator("timestamp")
    @classmethod
    def normalize_timestamp(cls, value):
        value = value.astimezone(UTC)
        if not date(1970, 1, 1) <= value.date() <= date(2149, 6, 6):
            raise ValueError("timestamp is outside the supported UTC date range")
        return value


class Publisher:
    def __init__(self):
        response = requests.post(
            f"{REGISTRY}/subjects/{SUBJECT}", json={"schema": SCHEMA}, timeout=10
        )
        response.raise_for_status()
        self.header = struct.pack(">BI", 0, response.json()["id"])
        self.kafka = Producer({
            "bootstrap.servers": BROKERS,
            "acks": "all",
            "enable.idempotence": True,
            "retry.backoff.ms": 100,
            "retry.backoff.max.ms": 2000,
            "delivery.timeout.ms": 12000,
        })
        self.lock = Lock()

    def publish(self, event):
        record = event.model_dump()
        record["event_id"] = str(event.event_id)
        record["timestamp"] = event.timestamp.astimezone(UTC)
        payload = io.BytesIO()
        payload.write(self.header)
        validate(record, schema)
        schemaless_writer(payload, schema, record)
        delivery = []
        with self.lock:
            self.kafka.produce(
                TOPIC, key=event.user_id, value=payload.getvalue(),
                on_delivery=lambda error, _: delivery.append(error),
            )
            if self.kafka.flush(13) or not delivery:
                raise TimeoutError("Kafka delivery timed out")
        if delivery[0] is not None:
            raise KafkaException(delivery[0])
        log.info("published %s %s %s", event.event_id, event.event_type, record["timestamp"])


def generate(publisher, stopped):
    interval = float(os.environ.get("GENERATOR_INTERVAL_SECONDS", "5"))
    while not stopped.is_set():
        fields = {
            "user_id": f"demo-user-{random.randint(1, 24)}",
            "movie_id": f"movie-{random.randint(1, 8)}",
            "device_type": random.choice(["MOBILE", "TV", "DESKTOP", "TABLET"]),
            "session_id": str(uuid4()),
        }
        actions = [("SEARCHED", 0, 0), ("VIEW_STARTED", 0, 1),
                   ("VIEW_PAUSED", 180, 181), ("VIEW_RESUMED", 181, 211)]
        if random.random() < 0.75:
            actions += [("VIEW_FINISHED", 5400, 5430), ("LIKED", 0, 5431)]
        started = datetime.now(UTC) - timedelta(days=random.randrange(10), seconds=5432)
        try:
            for event_type, progress, offset in actions:
                publisher.publish(MovieEvent(
                    **fields, event_type=event_type, progress_seconds=progress,
                    timestamp=started + timedelta(seconds=offset),
                ))
        except (KafkaException, TimeoutError, BufferError):
            log.exception("generator could not publish session %s", fields["session_id"])
        stopped.wait(interval)


@asynccontextmanager
async def lifespan(app):
    app.state.publisher = Publisher()
    stopped = Event()
    worker = None
    if os.environ.get("GENERATE_EVENTS", "true") == "true":
        worker = Thread(target=generate, args=(app.state.publisher, stopped), daemon=True)
        worker.start()
    try:
        yield
    finally:
        stopped.set()
        if worker:
            worker.join(timeout=15)


app = FastAPI(lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/events", status_code=201)
def post_event(event: MovieEvent):
    try:
        app.state.publisher.publish(event)
    except (KafkaException, TimeoutError, BufferError) as exc:
        log.warning("publish failed for %s: %s", event.event_id, exc)
        raise HTTPException(503, "Kafka publication failed") from exc
    return {"event_id": event.event_id}
