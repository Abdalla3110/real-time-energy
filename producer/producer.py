
"""
Replays the sliced UCI dataset into Kafka.

Changes from the original producer:
1. Reads the real UCI slice (data/energy_week.csv) instead of the generated CSV.
   Why: the TA rejected an AI-generated dataset, so every row must come from real
   household power measurements.
2. Sends one JSON message per minute-row, mapping the UCI column names to short
   field names (global_active_power, voltage, ...).
   Why: the source has no per-device events. The raw topic carries the measurement
   as recorded, and NiFi is responsible for shaping it for Spark.
3. Waits for the broker before producing (wait_for_kafka).
   Why: docker depends_on only waits for the Kafka container to be running, not
   for the broker to accept connections, so the first sends would fail.
4. Paces the replay with REPLAY_DELAY_SECONDS (default 0.1s) instead of one row
   per real minute.
   Why: 10,000 rows at real speed would take a week; the demo must look live.
5. Reads every setting from environment variables with defaults.
   Why: the same image runs locally and inside compose without code changes.
"""

import json
import os
import time
from datetime import datetime, timezone

import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient

CSV_PATH = os.getenv("CSV_PATH", "/app/data/energy_week.csv")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = os.getenv("TOPIC_RAW", "energy-raw")
DELAY = float(os.getenv("REPLAY_DELAY_SECONDS", "0.1"))
ROWS = int(os.getenv("REPLAY_ROWS", "10000"))

COLUMNS = {
    "Global_active_power": "global_active_power",
    "Global_reactive_power": "global_reactive_power",
    "Voltage": "voltage",
    "Global_intensity": "global_intensity",
    "Sub_metering_1": "sub_metering_1",
    "Sub_metering_2": "sub_metering_2",
    "Sub_metering_3": "sub_metering_3",
}


def wait_for_kafka(bootstrap, timeout=60):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for _ in range(timeout):
        try:
            admin.list_topics(timeout=5)
            print("kafka is up", flush=True)
            return
        except Exception:
            print("waiting for kafka...", flush=True)
            time.sleep(2)
    raise SystemExit("kafka did not come up in time")


def delivery_report(err, msg):
    if err is not None:
        print("delivery failed:", err, flush=True)


def main():
    df = pd.read_csv(CSV_PATH).head(ROWS)
    print("loaded", len(df), "rows from", CSV_PATH, flush=True)

    wait_for_kafka(BOOTSTRAP)
    producer = Producer({"bootstrap.servers": BOOTSTRAP})

    records = json.loads(df.to_json(orient="records", date_format="iso"))

    for i, rec in enumerate(records, start=1):
        event = {"timestamp": rec["timestamp"]}
        for src, dst in COLUMNS.items():
            event[dst] = rec[src]
        event["sent_at"] = datetime.now(timezone.utc).isoformat()

        producer.produce(
            TOPIC,
            key=str(i),
            value=json.dumps(event),
            callback=delivery_report,
        )
        producer.poll(0)
        time.sleep(DELAY)

        if i % 500 == 0:
            print("sent", i, "/", len(records), flush=True)

    producer.flush()
    print("done, sent", len(records), "messages to", TOPIC, flush=True)


if __name__ == "__main__":
    main()
