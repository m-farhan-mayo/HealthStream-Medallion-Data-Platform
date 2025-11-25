

> **HealthStream Medallion Data Platform** is an end-to-end real-time data engineering system built using a Medallion Architecture (Bronze → Silver → Gold).
> It ingests live hospital operational data via Kafka, stores it in PostgreSQL, transforms streaming data using dbt, and orchestrates automated workflows using Apache Airflow.
> The platform enables high-quality analytics for patient care, doctor performance, hospital KPIs, and operational intelligence.

### **✨ Features**

* **Real-Time Streaming Ingestion** using Kafka (Producer/Consumer)
* **Raw Bronze Storage** into PostgreSQL
* **Silver Layer Transformations**

  * Data cleaning
  * Standardization
  * Incremental modeling
  * SCD Type-2 on core entities
* **Gold Layer Analytics Models**

  * Doctor Performance
  * Daily & Monthly Admission KPIs
  * Patient Activity Metrics
  * Procedure Analysis
* **Automated Orchestration** with Airflow DAG

  * Daily dbt Silver → Gold runs
  * Incremental & SCD2 integrity maintained
* **Containerized Deployment** via Docker Compose

  * Kafka, Zookeeper
  * PostgreSQL & pgAdmin
  * Airflow Webserver + Scheduler
  * dbt Runner
  * Custom Producer/Consumer pipelines

### **📊 Technologies Used**

* Python
* Kafka (Streaming)
* PostgreSQL
* dbt
* Airflow
* Docker Compose
* Medallion Architecture

---

# 🧱 **Full Folder Structure for GitHub (Industry Standard)**

```
healthstream-medallion-data-platform/
│
├── README.md
├── docker-compose.yml
├── architecture-diagram.png   ← (to be created from structure below)
│
├── kafka/
│   ├── producer/
│   │   ├── Dockerfile
│   │   ├── producer.py
│   ├── consumer/
│       ├── Dockerfile
│       ├── consumer.py
│
├── postgres/
│   ├── data/                  ← volume
│   ├── init.sql
│
├── airflow/
│   ├── Dockerfile
│   ├── dags/
│   │   ├── dbt_orchestration_dag.py
│   └── requirements.txt
│
├── dbt/
│   ├── hospital_project/
│   │   ├── models/
│   │   │   ├── bronze/
│   │   │   ├── silver/
│   │   │   ├── gold/
│   │   ├── seeds/
│   │   ├── snapshots/
│   │   ├── tests/
│   └── profiles.yml
│
└── docs/
    ├── system-design.md
    ├── data-flow.md
    ├── kpis.md
```

---

# 🧩 **Architecture Breakdown for Diagram Creation**

Use this to draw a **professional architecture diagram**.

---

# 🟤 **1. Bronze Layer – Streaming Ingestion**

### **Sources → Kafka → Consumer → PostgreSQL (Bronze Tables)**

* **Producers**

  * `patients_raw`
  * `doctors_raw`
  * `admissions_raw`
  * `vitals_raw`
  * `procedures_raw`

* **Kafka Topics**

  * `patients`
  * `doctors`
  * `admissions`
  * `vitals`
  * `procedures`

* **Consumer**

  * Reads from topics
  * Inserts **directly into Bronze PostgreSQL tables**

---

# ⚪ **2. Silver Layer – Cleansing + Incremental + SCD2**

### dbt models transform Bronze → Silver

Operations:

* Data type corrections
* Deduplication
* Standardized naming
* SCD2 models (Patient, Doctor, Admission…)
* Incremental loads

Example tables:

* `patients_silver`
* `doctors_silver`
* `admissions_silver`
* `vitals_silver`
* `procedures_silver`

---

# 🟡 **3. Gold Layer – Business Metrics & KPIs**

Your gold models include:

### 📌 **Doctor Performance**

* total_patients
* total_procedures
* avg_procedure_per_patient

### 📌 **Hospital KPIs**

* daily_admissions
* monthly_admissions
* patient_visit_frequency
* critical_vitals_alerts

These are **clean, aggregated, business-ready analytics tables**.

---

# 🧭 **4. Orchestration Layer (Airflow)**

DAG Flow:

```
Sensor → Run Silver Models → Run Gold Models → Success
```

* Runs daily or hourly
* Uses BashOperator to call dbt
* Full scheduling + automation

---

# 🐳 **5. Containerization (Docker Compose)**

All services run in coordinated containers:

```
Kafka
Zookeeper
PostgreSQL
pgAdmin
Producer
Consumer
Airflow (webserver + scheduler)
dbt runner
```

This makes the system portable, reproducible, and production-like.

---

# 🖼️ **6. You can draw this final diagram**

Here is the exact structure to draw graphically:

```
             ┌────────────────────┐
             │    Data Sources     │
             │  (Streaming Events) │
             └─────────┬──────────┘
                       ↓
                ┌────────────┐
                │   Kafka     │
                └──────┬─────┘
                       ↓
                ┌────────────┐
                │  Consumer   │
                └──────┬─────┘
                       ↓
             ┌────────────────────┐
             │  Bronze (Postgres) │
             └──────┬────────────┘
                    ↓
          ┌───────────────────────┐
          │   dbt Silver Models   │
          │ (Incremental + SCD2)  │
          └──────┬────────────────┘
                 ↓
        ┌──────────────────────────┐
        │   dbt Gold Analytics     │
        │ (Doctor KPIs, Admissions)│
        └───────────┬─────────────┘
                    ↓
       ┌──────────────────────────┐
       │   Airflow Orchestration  │
       │ (Run Silver → Gold DAG)  │
       └──────────────────────────┘
