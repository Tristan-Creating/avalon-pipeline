#!/usr/bin/env python3
"""Enrollment event producer — simulates live activity on the Avalon intranet.

Reads real student/course ids from the operational database so every event is
referentially plausible, then emits enrollment events to Kafka at a steady
rate. Mirrors the statistical design of the historical dataset: ~80 % of
enrollments stay inside the student's own faculty, levels always match.

A small share of events (--corrupt-rate) is deliberately malformed to exercise
the consumer's dead-letter path during demos.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import signal
import sys
import time

import psycopg2
from confluent_kafka import Producer

from pipeline_lib import make_enrollment_event

log = logging.getLogger("producer")

CURRENT_ACADEMIC_YEAR = 2025


def load_catalog(dsn: str):
    """Active students (with faculty/level) and courses, for plausible events."""
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT s.student_id, p.faculty_id, p.level
            FROM app.students s JOIN app.programs p ON p.program_id = s.program_id
            WHERE s.status = 'active'
        """)
        students = cur.fetchall()
        cur.execute("SELECT course_id, faculty_id, level FROM app.courses")
        courses = cur.fetchall()
    if not students or not courses:
        sys.exit("operational database is empty — seed it first (avalon-infra/scripts/seed.sh)")
    return students, courses


def pick_event(rng: random.Random, students, courses_by_key) -> dict:
    student_id, faculty_id, level = rng.choice(students)
    if rng.random() < 0.8 and (faculty_id, level) in courses_by_key:
        course_id = rng.choice(courses_by_key[(faculty_id, level)])
    else:
        pool = [c for (f, lv), ids in courses_by_key.items() if lv == level and f != faculty_id for c in ids]
        course_id = rng.choice(pool)
    return make_enrollment_event(student_id, course_id, CURRENT_ACADEMIC_YEAR)


def corrupt(rng: random.Random, event: dict) -> dict:
    """Damage an event in one of several realistic ways."""
    bad = dict(event)
    mode = rng.choice(["drop_field", "bad_type", "bad_year", "bad_uuid"])
    if mode == "drop_field":
        bad.pop(rng.choice(["student_id", "course_id", "occurred_at"]))
    elif mode == "bad_type":
        bad["student_id"] = str(bad["student_id"])
    elif mode == "bad_year":
        bad["academic_year"] = 1789
    elif mode == "bad_uuid":
        bad["event_id"] = "not-a-uuid"
    return bad


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "avalon.enrollments"))
    parser.add_argument("--dsn", default=os.getenv("AVALON_DSN", "postgresql://avalon:avalon_dev_password@postgres:5432/avalon"))
    parser.add_argument("--rate", type=float, default=float(os.getenv("PRODUCER_RATE", "2.0")), help="events per second")
    parser.add_argument("--corrupt-rate", type=float, default=float(os.getenv("PRODUCER_CORRUPT_RATE", "0.02")))
    parser.add_argument("--burst", type=int, default=int(os.getenv("PRODUCER_BURST", "0")), help="emit N events then exit (0 = run forever)")
    parser.add_argument("--seed", type=int, default=None, help="seed the RNG for reproducible bursts")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    rng = random.Random(args.seed)

    students, courses = load_catalog(args.dsn)
    courses_by_key: dict = {}
    for course_id, faculty_id, level in courses:
        courses_by_key.setdefault((faculty_id, level), []).append(course_id)
    log.info("catalog loaded: %d active students, %d courses", len(students), len(courses))

    producer = Producer({"bootstrap.servers": args.bootstrap, "acks": "all", "linger.ms": 50})

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    sent = 0
    interval = 1.0 / args.rate if args.rate > 0 else 0
    while running:
        event = pick_event(rng, students, courses_by_key)
        if rng.random() < args.corrupt_rate:
            event = corrupt(rng, event)
        # key by student id so one student's events stay ordered within a partition
        key = str(event.get("student_id", "corrupt"))
        producer.produce(args.topic, key=key, value=json.dumps(event).encode("utf-8"))
        producer.poll(0)
        sent += 1
        if sent % 100 == 0:
            log.info("produced %d events", sent)
        if args.burst and sent >= args.burst:
            break
        if interval:
            time.sleep(interval)

    producer.flush(10)
    log.info("done — %d events produced", sent)


if __name__ == "__main__":
    main()
