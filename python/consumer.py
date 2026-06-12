#!/usr/bin/env python3
"""Streaming loader: Kafka → staging.raw_enrollment_events.

Delivery semantics: at-least-once from Kafka, made effectively-once in the
warehouse by an idempotent insert (event_id primary key, ON CONFLICT DO
NOTHING). Offsets are committed only after the database transaction commits.

Error handling: messages that fail parsing or validation are published to the
dead-letter topic with the rejection reason in a header — the pipeline never
silently drops or silently accepts bad data.
"""

from __future__ import annotations

import logging
import os
import signal
import sys

import psycopg2
import psycopg2.extras
from confluent_kafka import Consumer, KafkaError, Producer

from pipeline_lib import parse_event, to_staging_row, validate_event

log = logging.getLogger("consumer")

STAGING_DDL = """
CREATE SCHEMA IF NOT EXISTS staging;
CREATE TABLE IF NOT EXISTS staging.raw_enrollment_events (
    event_id      UUID PRIMARY KEY,
    event_type    TEXT NOT NULL,
    occurred_at   TIMESTAMPTZ NOT NULL,
    student_id    INT NOT NULL,
    course_id     INT NOT NULL,
    academic_year INT NOT NULL,
    source        TEXT NOT NULL,
    payload       JSONB NOT NULL,
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_raw_events_loaded_at
    ON staging.raw_enrollment_events (loaded_at);
"""

INSERT_SQL = """
INSERT INTO staging.raw_enrollment_events
    (event_id, event_type, occurred_at, student_id, course_id, academic_year, source, payload)
VALUES %s
ON CONFLICT (event_id) DO NOTHING
"""


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "avalon.enrollments")
    dlq_topic = os.getenv("KAFKA_DLQ_TOPIC", "avalon.enrollments.dlq")
    group = os.getenv("KAFKA_GROUP", "avalon-warehouse-loader")
    dsn = os.getenv("AVALON_DSN", "postgresql://avalon:avalon_dev_password@postgres:5432/avalon")
    batch_size = int(os.getenv("CONSUMER_BATCH_SIZE", "200"))
    poll_timeout = float(os.getenv("CONSUMER_POLL_TIMEOUT", "1.0"))

    conn = psycopg2.connect(dsn)
    conn.autocommit = False
    with conn.cursor() as cur:
        cur.execute(STAGING_DDL)
    conn.commit()

    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([topic])
    dlq = Producer({"bootstrap.servers": bootstrap, "acks": "all"})

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    total_ok = total_rejected = 0
    log.info("consuming %s (group=%s) → staging.raw_enrollment_events; DLQ=%s", topic, group, dlq_topic)

    try:
        while running:
            messages = consumer.consume(num_messages=batch_size, timeout=poll_timeout)
            if not messages:
                continue

            rows, rejected = [], 0
            for msg in messages:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        log.error("kafka error: %s", msg.error())
                    continue
                try:
                    event = parse_event(msg.value())
                    reason = validate_event(event)
                except ValueError as exc:
                    event, reason = None, str(exc)
                if reason is None:
                    rows.append(to_staging_row(event))
                else:
                    rejected += 1
                    dlq.produce(
                        dlq_topic,
                        key=msg.key(),
                        value=msg.value(),
                        headers={"rejection_reason": reason.encode("utf-8")},
                    )

            if rows:
                with conn.cursor() as cur:
                    psycopg2.extras.execute_values(cur, INSERT_SQL, rows, page_size=500)
            conn.commit()          # 1. data is durable
            dlq.flush(5)           # 2. rejects are durable
            consumer.commit(asynchronous=False)  # 3. only then move the offset

            total_ok += len(rows)
            total_rejected += rejected
            log.info("batch: %d loaded, %d rejected (totals: %d / %d)", len(rows), rejected, total_ok, total_rejected)
    finally:
        consumer.close()
        conn.close()
        log.info("stopped — %d loaded, %d sent to DLQ", total_ok, total_rejected)


if __name__ == "__main__":
    sys.exit(main())
