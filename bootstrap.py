import os
from pathlib import Path

import requests
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

BROKERS = os.environ["KAFKA_BROKERS"]
REGISTRY = os.environ["SCHEMA_REGISTRY"]
TOPIC = "movie-events"
SUBJECT = f"{TOPIC}-value"
SCHEMA = Path(__file__).with_name("movie_event.avsc").read_text()


def register_schema():
    url = f"{REGISTRY}/subjects/{SUBJECT}/versions"
    response = requests.post(url, json={"schema": SCHEMA}, timeout=10)
    response.raise_for_status()
    schema_id = response.json()["id"]
    response = requests.post(f"{REGISTRY}/subjects/{SUBJECT}", json={"schema": SCHEMA}, timeout=10)
    response.raise_for_status()
    version = response.json()["version"]
    print(f"{SUBJECT}: version={version}, id={schema_id}", flush=True)


def create_topic():
    client = AdminClient({"bootstrap.servers": BROKERS})
    topic = NewTopic(TOPIC, 3, 3, config={"min.insync.replicas": "1"})
    try:
        client.create_topics([topic], request_timeout=25)[TOPIC].result()
    except KafkaException as exc:
        if exc.args[0].name() != "TOPIC_ALREADY_EXISTS":
            raise


if __name__ == "__main__":
    create_topic()
    register_schema()
