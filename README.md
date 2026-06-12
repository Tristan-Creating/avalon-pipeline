# Avalon University — Real-Time Data Pipeline (Block 3)

Streams enrollment events from the Avalon intranet into the university
warehouse: **Kafka → validated landing zone → dbt star schema**, orchestrated
by **Airflow** with data-quality gates and a dead-letter queue.

Built on top of the [Block 2 platform](../avalon-infra) (Postgres, Kafka,
Prometheus/Grafana) — bring that up first.

```
            ┌────────────┐   avalon.enrollments    ┌────────────┐
 intranet → │  producer  │ ──────────────────────▶ │  consumer  │──▶ staging.raw_enrollment_events
 (simulated)└────────────┘            │             └─────┬──────┘         (idempotent, event_id PK)
                                      │ invalid events    │
                                      ▼                   │   every 15 min (Airflow)
                          avalon.enrollments.dlq          ▼
                          (+ rejection_reason header)   dbt build ──▶ warehouse.dim_* / fact_enrollments
                                                          │               ▲ schema + singular tests
                                                          └──▶ ops.pipeline_runs (Grafana)
```

## Quickstart

```bash
# 0. platform first (see ../avalon-infra) — postgres, kafka, monitoring, seeded data

# 1. build & start the pipeline (producer, consumer, Airflow)
docker compose up -d --build

# 2. watch it work
docker logs -f avalon-consumer          # batches loading, rejects going to DLQ
open http://localhost:8081              # Airflow (admin / avalon_airflow) — DAG: avalon_elt

# 3. unit tests
pip install pytest && pytest tests/ -v
```

## How each requirement is met

| Requirement | Where |
|---|---|
| Real-time ingestion | `python/producer.py` → Kafka → `python/consumer.py`; offsets committed only after the DB transaction (at-least-once + idempotent insert = effectively-once) |
| Transformation (ELT) | dbt project in `sql/` — staging views + star-schema marts; batch history and stream merged with explicit precedence |
| Automation / orchestration | `dags/avalon_elt.py` — every 15 min: source freshness → `dbt build` → metrics snapshot; retries ×2, no catchup, single active run |
| Data quality control | dbt schema tests (unique, not_null, relationships, accepted_values) + singular tests (grade range, no future dates) — a failing test fails the run |
| Error handling | malformed events → `avalon.enrollments.dlq` with `rejection_reason` header; nothing silently dropped; DLQ visible in Kafka UI |
| Monitoring | `ops.pipeline_runs` (fact counts, stream share, DQ status) for Grafana's SQL datasource; consumer lag via kafka-exporter (Block 2); Airflow task states |
| Tests | `tests/test_pipeline_lib.py` — pure-function unit tests for event building, parsing, validation (run without infrastructure) |

## Repository layout

```
├── dags/avalon_elt.py        # Airflow DAG (freshness → dbt build → metrics)
├── python/
│   ├── pipeline_lib.py       # pure event functions (unit-tested)
│   ├── producer.py           # simulated intranet enrollments → Kafka
│   └── consumer.py           # Kafka → staging, DLQ for invalid events
├── sql/                      # dbt project (profile reads env vars)
│   ├── models/staging/       # views over app schema + event landing zone
│   ├── models/marts/         # dim_student, dim_course, dim_date, fact_enrollments
│   └── tests/                # singular data-quality tests
├── tests/                    # pytest unit tests
├── docker/                   # Airflow (+dbt) and pipeline images
└── docker-compose.yml        # attaches to the external "avalon" network
```

## Design decisions

- **Landing zone pattern** — raw events are persisted untransformed
  (`payload JSONB` kept verbatim) before any modelling: replayable, auditable,
  and the contract between streaming and batch worlds.
- **dbt owns the warehouse schema** — the hand-written ELT from Block 2
  (`load_warehouse.sql`) is superseded; integrity is now enforced by tests
  (`relationships`) instead of FK constraints, the standard warehouse trade-off.
- **Batch wins over stream** — when both know the same enrollment (student ×
  course × year), the seeded record carries grades and final status; the
  streamed one is `in_progress` by definition.
- **Deliberate corruption** — the producer emits ~2 % malformed events
  (missing fields, wrong types, absurd years) so the DLQ path is demonstrably
  exercised, not theoretical.

## Demo choreography (for the video)

1. `docker logs -f avalon-consumer` — show batches with occasional rejects.
2. Kafka UI (`:8080`): `avalon.enrollments` flowing, `.dlq` with rejection headers.
3. Airflow (`:8081`): trigger `avalon_elt`, walk the three green tasks.
4. Postgres: `SELECT record_source, count(*) FROM warehouse.fact_enrollments GROUP BY 1;`
   — streamed enrollments standing next to history.
5. Grafana: ops.pipeline_runs panel climbing after each run.
