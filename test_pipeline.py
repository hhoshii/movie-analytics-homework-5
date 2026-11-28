import os
import time
import unittest
from datetime import UTC
from uuid import uuid4

import clickhouse_connect
import requests


class PipelineTest(unittest.TestCase):
    def test_event_reaches_clickhouse(self):
        event_id = str(uuid4())
        timestamp = "2001-01-01T12:00:00.123+00:00"
        event = {
            "event_id": event_id,
            "user_id": f"test-{event_id}",
            "movie_id": "test-movie",
            "event_type": "VIEW_FINISHED",
            "timestamp": timestamp,
            "device_type": "TABLET",
            "session_id": f"session-{event_id}",
            "progress_seconds": 321,
        }
        url = f"{os.environ['PRODUCER_URL']}/events"
        invalid = requests.post(url, json={**event, "event_type": "UNKNOWN"}, timeout=20)
        self.assertEqual(invalid.status_code, 422, invalid.text)
        response = requests.post(url, json=event, timeout=20)
        self.assertEqual(response.status_code, 201, response.text)
        self.assertEqual(response.json(), {"event_id": event_id})

        client = clickhouse_connect.get_client(
            host=os.environ["CLICKHOUSE_HOST"],
            username=os.environ["CLICKHOUSE_USER"],
            password=os.environ["CLICKHOUSE_PASSWORD"],
        )
        self.addCleanup(client.close)
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            rows = client.query(
                """SELECT toString(event_id), user_id, movie_id, event_type, timestamp,
                          device_type, session_id, progress_seconds
                   FROM movie_events FINAL WHERE event_id = {id:UUID}""",
                parameters={"id": event_id},
            ).result_rows
            if rows:
                row = list(rows[0])
                row[4] = row[4].replace(tzinfo=UTC).isoformat(timespec="milliseconds")
                self.assertEqual(len(rows), 1)
                self.assertEqual(row, list(event.values()))
                return
            time.sleep(0.5)
        self.fail(f"Event {event_id} did not reach ClickHouse")


if __name__ == "__main__":
    unittest.main()
