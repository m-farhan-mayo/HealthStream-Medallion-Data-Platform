Nice — love this. Below I’ll give you a **phase-by-phase project plan** (no fluff) to build an end-to-end **hospital streaming pipeline**:

Kafka producer (messy streaming hospital data) → Kafka topics → Python consumer → Postgres raw tables → dbt incremental + SCD Type 2 to produce silver/gold tables → Airflow orchestration — all running in Docker. Each phase lists objectives, concrete tasks, artifacts, acceptance criteria, and useful code/templates you can use immediately.

I won’t give durations — just clear phases and checkpoints so you can move at your own pace.

# Overview — domain & tables

You said 5 tables. I’ll use these common hospital domains:

1. **patients** (personal info)
2. **doctors** (clinician records)
3. **admissions** (patient visits / encounters)
4. **vitals** (time series measurements)
5. **procedures** (diagnostic / treatment events)

Producer script will emit messy JSON events that may contain different event types (patient_upsert, doctor_upsert, admission_event, vitals_reading, procedure_event) or full-row snapshots for each table. Consumer writes raw JSON into Postgres `raw_*` tables. dbt will transform and implement SCD Type 2 where relevant (patients, doctors, maybe admissions), and incremental models for high-frequency tables (vitals).

---

# Phase 0 — Repo & infra scaffold (first thing)

Objective: create reproducible project scaffolding so subsequent phases plug in smoothly.

Tasks:

* Create repo structure (see example below).
* Add `docker-compose.yml` with services: Zookeeper, Kafka, Postgres, Producer (dev), Consumer, Airflow (dev), dbt runner (or dbt in Airflow), and optionally Schema Registry later.
* Add `Makefile` or scripts to `up/down/test` the stack.

Artifact: repository with folders:

```
hospital-streaming/
├─ docker-compose.yml
├─ producer/
│  ├─ Dockerfile
│  ├─ producer.py
│  └─ requirements.txt
├─ consumer/
│  ├─ Dockerfile
│  ├─ consumer.py
│  └─ requirements.txt
├─ dbt/
│  ├─ dbt_project.yml
│  ├─ models/
│  └─ profiles.yml (or mount via ~/.dbt)
├─ airflow/
│  └─ dags/
├─ sql/                # SQL for raw table schemas
└─ README.md
```

Acceptance: `docker-compose up --build` starts core containers and you can exec into kafka/postgres.

---

# Phase 1 — Messy data generator (producer)

Objective: generate intentionally messy streaming data for all 5 domains.

What “messy” means (implement intentionally many of these):

* missing values and nulls
* fields with wrong types (e.g., `'-'` for date, numbers as strings)
* inconsistent ID formats (`pat-123`, `123`, `000123`)
* duplicate events and out-of-order timestamps
* timezone variations and different date formats (`2025-11-19`, `19-11-2025`, `11/19/2025`, epoch)
* partial JSON (malformed occasionally)
* fields renamed or extra fields in some events
* injected noise characters or HTML tags in text fields
* test rows designed to break schema (long strings, negative ages)
* referential integrity violations (admission references non-existent patient)
* simultaneous updates to multiple tables (transactional-like multi-event bursts)

Producer design:

* Single process that randomly picks event types and emits JSON to Kafka.
* Add flags to control messiness levels (low/medium/high) so you can gradually increase complexity.
* Include occasional bulk bursts and also very high-frequency messages for `vitals`.

Example snippet (generator logic — paste into `producer/producer.py`):

```python
# sketch: produce messy hospital events (snippet)
import random, json, time, os
from datetime import datetime, timedelta
from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS","kafka:9092"),
                         value_serializer=lambda v: json.dumps(v).encode())

def random_date():
    # output in random formats to simulate messiness
    dt = datetime.utcnow() - timedelta(minutes=random.randint(0, 10000))
    fmt = random.choice(["%Y-%m-%dT%H:%M:%S", "%d-%m-%Y %H:%M:%S", "%m/%d/%Y", "epoch"])
    if fmt == "epoch":
        return int(dt.timestamp())
    return dt.strftime(fmt)

def gen_patient():
    # sometimes missing fields, wrong types
    if random.random() < 0.05:
        name = None
    else:
        name = random.choice(["Muhammad Farhan", "Ayesha", "<b>John</b>", ""])
    return {
      "type":"patient_upsert",
      "patient_id": random.choice(["pat-{:03d}".format(random.randint(1,5)), str(random.randint(1,200))]),
      "name": name,
      "dob": random.choice([random_date(), "-", None]),
      "phone": random.choice(["+92-300-1234567", "03001234567", ""]),
      "address": random.choice(["Street 1", "Area X", "<script>..</script>"]),
      "ts": random_date()
    }

# main loop
while True:
    evt = random.choice([gen_patient, gen_doctor, gen_admission, gen_vitals, gen_procedure])()
    producer.send("hospital_events", evt)
    time.sleep(random.random()*0.3)
```

Deliverable: producer emits to `hospital_events` topic with configurable messiness.

Acceptance: using `kafka-console-consumer` you can see malformed, duplicated and mixed-format messages.

---

# Phase 2 — Raw schema & consumer that persists raw events

Objective: capture every event into Postgres raw tables for auditable lineage.

Design:

* Have a single raw ingest table `events_raw` storing:

  * `event_id` (surrogate / UUID)
  * `topic`, `partition`, `offset`
  * `event_ts` (as seen in payload)
  * `ingest_ts` (server timestamp)
  * `event_type`
  * `payload` (jsonb)
  * `producer_metadata` (optional)
* Also create `raw_patients`, `raw_doctors`, etc. as **optional** flattened/parsing steps — but start with single `events_raw` for simplicity.

Consumer responsibilities:

* Read from Kafka, parse, and insert into `events_raw`.
* Ensure **at-least-once** or **exactly-once-like** behavior: write to DB first then commit offset (so DB is authoritative); but to avoid duplicates use unique constraints or idempotent keys in Postgres and consumer logic to dedupe.
* Use transactions: `BEGIN`, insert, `COMMIT`, then `consumer.commit()` with the offset.
* Batch writes for throughput (e.g., buffer 100 messages then upsert).
* Record parse errors into a `dead_letter` table for later analysis.

Consumer code sketch (core logic):

```python
# consumer.py - simplified
consumer = KafkaConsumer('hospital_events', bootstrap_servers=BOOTSTRAP, enable_auto_commit=False, ...)
conn = psycopg2.connect(...)
init_tables(conn)

buffer = []
for msg in consumer:
    buffer.append((msg.topic, msg.partition, msg.offset, datetime.utcnow(), msg.value.decode('utf-8')))
    if len(buffer) >= 100:
        with conn:
            with conn.cursor() as cur:
                execute_values(cur, "INSERT INTO events_raw (topic, partition, offset, ingest_ts, payload) VALUES %s ON CONFLICT DO NOTHING", buffer)
        consumer.commit()  # commit offsets only after DB success
        buffer=[]
```

Artifacts: SQL DDL for `events_raw`, `dead_letter`.

Acceptance: After producing messages, `events_raw` contains JSON payloads, and offsets are committed only after DB writes; dead-letter captures malformed rows.

---

# Phase 3 — Staging & light parsing

Objective: create first-pass staging tables that extract business keys from raw payloads.

Steps:

* Build dbt `stg_` models that:

  * parse `payload->>'patient_id'` etc
  * normalize date formats using dbt macros (try multiple formats)
  * coerce types with `try_cast`/safe conversion
  * flag suspect rows (e.g., negative age, missing required id)
* Add simple dbt tests (`not_null`, `unique`) for business keys where appropriate.
* Where parsing fails, write to `stg_err_*` or leave flagged with `is_valid = false`.

Example dbt `models/stg_patients.sql`:

```sql
with raw as (
  select
    id,
    payload::json ->> 'patient_id' as patient_id_raw,
    payload::json ->> 'name' as name_raw,
    payload::json ->> 'dob' as dob_raw,
    payload::json as raw
  from {{ ref('events_raw') }}
  where payload::json ->> 'type' = 'patient_upsert'
)

select
  id,
  coalesce(nullif(patient_id_raw, ''), null) as patient_id,
  nullif(name_raw, '') as name,
  -- try parsing multiple date formats using macro parse_date(...)
  {{ parse_date('dob_raw') }} as dob,
  raw,
  case when patient_id is null then false else true end as is_valid
from raw
```

(You’ll create `parse_date` macro to attempt multiple formats and return null on failure.)

Acceptance: `stg_patients` contains mostly parsed rows and invalids are flagged for review.

---

# Phase 4 — Deduplication & business key stabilization

Objective: make sure business keys are consistent and create reliable business keys for SCD2.

Tasks:

* Normalize IDs: strip prefixes, zero-pad, or generate surrogate business key (e.g., SHA1 of name+dob+phone) where `patient_id` missing.
* Generate `row_hash` for change detection (hash of all relevant business fields).
* Consider adding an incrementing `event_ingest_id` for ordering.

Acceptance: Each entity (patient/doctor) has a stable `business_key` column and `row_hash`.

---

# Phase 5 — Implement SCD Type 2 in dbt (core)

Objective: model slowly changing entities (patients, doctors) with SCD Type 2 using dbt incremental models or snapshots.

Approaches:

* **dbt snapshots**: built-in snapshot feature supports SCD2 with `strategy: timestamp` or `check`.
* **Incremental model with merge/upsert (dbt + Postgres MERGE/INSERT ON CONFLICT)**: compute `is_current, valid_from, valid_to` fields and use incremental `merge` logic.
* Option A: Use dbt snapshot for straightforward SCD2 on a staging model.
* Option B: Create custom incremental materialization that does MERGE by business key and `row_hash`.

I recommend **dbt snapshot** for learning, then custom incremental MERGE for production control.

### dbt snapshot example (simplified)

`models/snapshots/patients_snapshot.sql`

```sql
{% snapshot patients_snapshot %}
{{
  config(
    target_schema='snapshots',
    target_database=var('db', 'airflow'),
    unique_key='business_key',
    strategy='check',
    check_cols=['row_hash']   -- when row_hash changes, it creates new version
  )
}}
select
  business_key,
  patient_id,
  name,
  dob,
  phone,
  row_hash,
  ingest_ts
from {{ ref('stg_patients') }}
{% endsnapshot %}
```

Snapshot output will contain `dbt_valid_from`, `dbt_valid_to`, `dbt_is_current` fields.

### Or dbt incremental merge example (Postgres)

`models/mart_patients.sql` (incremental):

```sql
{{ config(materialized='incremental', unique_key='business_key') }}

with src as (
  select
    business_key,
    patient_id,
    name,
    dob,
    phone,
    row_hash,
    ingest_ts
  from {{ ref('stg_patients') }}
  where is_valid
)
select * from src

{% if is_incremental() %}
-- Merge logic: perform UPDATE to close old records and INSERT new ones
begin;
-- 1) update old current records where row_hash changed
update mart.patients as t
set dbt_valid_to = s.ingest_ts, dbt_is_current = false
from src s
where t.business_key = s.business_key
  and t.dbt_is_current = true
  and t.row_hash != s.row_hash;

-- 2) insert new records for changed business_keys
insert into mart.patients (business_key, patient_id, name, dob, phone, row_hash, dbt_valid_from, dbt_valid_to, dbt_is_current)
select s.business_key, s.patient_id, s.name, s.dob, s.phone, s.row_hash, s.ingest_ts, null, true
from src s
left join mart.patients t on t.business_key = s.business_key and t.dbt_is_current = true
where t.business_key is null or t.row_hash != s.row_hash;
commit;
{% endif %}
```

Note: Use transactions and lock strategies for concurrent runs.

Acceptance: `mart.patients` shows history rows per `business_key` with `dbt_is_current` = true for the latest version, and older versions closed with `dbt_valid_to`.

---

# Phase 6 — High-frequency tables & incremental patterns (vitals)

Objective: handle streaming time-series efficiently.

Design choices:

* For `vitals`, use append-only `vitals_raw` table. For transforms: use incremental dbt models that append newer rows by `ingest_ts` or `event_ts`.
* Use partitioning in Postgres (by date) for performance eventually.
* Use `dbt` incremental model with a `where` clause `where event_ts > (select max(event_ts) from {{this}})`.

Acceptance: new vitals arrive and are incrementally added to `mart.vitals` without reprocessing all historical rows.

---

# Phase 7 — Orchestration with Airflow

Objective: schedule and orchestrate dbt jobs and occasional consumer/housekeeping tasks.

Typical DAGs:

* `hourly_dbt` — runs dbt snapshots and incremental models
* `daily_quality_checks` — runs dbt tests and custom SQL checks; writes results to monitoring table
* `repair_ingest` — reprocess dead-letter events or re-run historical ingestion

Implementation notes:

* Use `DockerOperator` or `BashOperator` to run `dbt run`, `dbt snapshot`, `dbt test`.
* Carefully set dependencies: snapshots then incremental transforms then tests.
* Use Airflow Connections to store Postgres/Kafka credentials.

Airflow DAG snippet (dbt run):

```python
from airflow import DAG
from airflow.operators.bash import BashOperator
# ...
dbt_run = BashOperator(
    task_id='dbt_run',
    bash_command='cd /opt/airflow/dbt && dbt deps && dbt snapshot --profiles-dir ~/.dbt && dbt run --profiles-dir ~/.dbt'
)
```

Acceptance: You can trigger DAG run in Airflow UI and see dbt snapshot + run complete; errors logged.

---

# Phase 8 — Data quality, tests & monitoring

Objective: ensure data reliability and catch regressions.

What to implement:

* dbt tests:

  * `not_null(business_key)`
  * `unique(business_key, dbt_valid_from)` etc.
  * custom tests for implausible vitals (heart rate > 300)
* Schema-level constraints in Postgres for critical fields
* Dead-letter monitoring dashboard (rows counts per reason)
* Basic consumer and Kafka metrics: consumer lag, offsets, error counts
* Airflow alerts (email/Slack) on failed DAGs

Acceptance: dbt tests run in CI and Airflow alerts on failure.

---

# Phase 9 — Scaling, resilience & production hardening

Objective: learn and apply production patterns.

Key topics to practice:

* Consumer groups and partitioning (increase parallelism)
* Idempotent writes and exactly-once semantics patterns
* Backup/restore and disaster recovery plan for Postgres
* Secrets management (Airflow Connections, Vault)
* Schema registry & Avro/Protobuf for event contract (optional)
* Performance: indexing, partitioning, vacuum/analyze
* Observability: Prometheus exporters, Grafana dashboards

Acceptance: run multiple consumers, measure throughput, ensure no duplicates with re-processing.

---

# Phase 10 — Testing, CI/CD & docs

Objective: automatable deployments and reproducible tests.

Add to repo:

* Unit tests for producer/consumer functions (simulate Kafka messages)
* Integration test that brings up docker-compose and runs a small end-to-end test (produce 100 events, run consumer, run dbt, assert mart tables)
* GitHub Actions pipeline to run tests & dbt build on PRs
* `README` with runbook and run commands

Acceptance: CI passes on PRs; integration test validates E2E.

---

# Extra: examples & templates you can copy now

## events_raw DDL (Postgres)

```sql
CREATE TABLE IF NOT EXISTS events_raw (
  id bigserial PRIMARY KEY,
  topic text,
  partition integer,
  offset bigint,
  ingest_ts timestamptz DEFAULT now(),
  event_ts timestamptz NULL,
  event_type text,
  payload jsonb,
  UNIQUE(topic, partition, offset)
);

CREATE TABLE IF NOT EXISTS dead_letter (
  id bigserial PRIMARY KEY,
  events_raw_id bigint,
  reason text,
  created_at timestamptz DEFAULT now()
);
```

## Consumer commit pattern (pseudocode)

```python
# fetch messages batch -> process -> write DB -> commit offsets
msgs = consumer.poll(timeout_ms=5000, max_records=500)
# parse to rows
with conn:
    with conn.cursor() as cur:
        execute_values(cur, "INSERT ... ON CONFLICT DO NOTHING", rows)
consumer.commit()  # commit offsets only after DB commit
```

## dbt SCD2 key points

* compute `business_key` and `row_hash` in staging
* use `dbt snapshot` with `unique_key=business_key` and `check_cols=['row_hash']` OR use custom MERGE logic
* include metadata: `dbt_valid_from`, `dbt_valid_to`, `dbt_is_current`, `dbt_changed_by` (ingest job id)

---

# Checkpoints & how to validate progress

At the end of each phase, make sure you can answer “yes” to these:

* Phase 1: Can I produce messy events and view them in Kafka?
* Phase 2: Are all events reliably stored in `events_raw` and offset commits happen after DB writes?
* Phase 3: Do `stg_*` tables parse business keys and flag invalid rows?
* Phase 4: Do I have stable `business_key` and `row_hash`?
* Phase 5: Does `mart.*` show SCD2 history for patients & doctors with current flags?
* Phase 6: Are vitals incrementally ingested with no reprocessing of entire history?
* Phase 7: Does Airflow trigger dbt snapshots and runs successfully?
* Phase 8: Are dbt tests passing and dead-letter rows monitored?

If any checkpoint fails, capture logs and we’ll debug step-by-step.

---

# Risks & pitfalls (watch for these)

* Committing Kafka offsets before DB write → data loss.
* Race conditions on SCD2 if multiple dbt runs execute concurrently — use locks or run sequentially.
* Unbounded growth of snapshots/partitions — add retention / archival strategies.
* Not handling schema evolution — add schema registry or defensive parsing.
* Using `auto_commit` in Kafka consumer in production — use manual commit after successful DB writes.

---

# What I can generate immediately for you (pick any, I’ll produce it right now)

* full `docker-compose.yml` tuned for this hospital project (dev-friendly, mounts, volumes)
* complete producer script that generates messy hospital events (for all 5 tables) + Dockerfile
* robust consumer script that batches, upserts to Postgres, commits offsets safely + Dockerfile
* dbt project skeleton with `stg_`, SCD2 snapshot, and incremental models (patients, doctors, admissions, vitals)
* Airflow DAGs to orchestrate dbt snapshot/run/test and a DAG to reprocess dead-letter
* end-to-end integration test script (invokes docker-compose, runs flow, asserts outputs)
* CI (GitHub Actions) workflow to run tests and dbt build

Tell me which single artifact you want right now and I’ll generate it in full (e.g., “give me the full producer script + Dockerfile” or “generate dbt SCD2 models for patients & doctors”). I’ll produce it immediately.
