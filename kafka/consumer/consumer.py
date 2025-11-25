import json
import time
import psycopg2
from kafka import KafkaConsumer, KafkaProducer

# ---------------------------
# Configs
# ---------------------------
KAFKA_BROKER = "kafka:9092"
TOPIC = "hospital_raw_data"
DLQ_TOPIC = "hospital_raw_dlq"

POSTGRES_CONFIG = {
    "dbname": "hospital_db",
    "user": "hospital_user",
    "password": "hospital_pass",
    "host": "postgres",
    "port": 5432,
}

# ---------------------------
# Table Schemas (schema evolution ready)
# ---------------------------
TABLE_COLUMNS = {
    "patients": ["patient_id", "name", "age", "gender", "admission_date", "raw_payload"],
    "doctors": ["doctor_id", "name", "department", "experience_years", "raw_payload"],
    "admissions": ["admission_id", "patient_id", "doctor_id", "reason", "admission_date", "raw_payload"],
    "vitals": ["vital_id", "patient_id", "heart_rate", "bp", "recorded_at", "raw_payload"],
    "procedures": ["procedure_id", "patient_id", "procedure_name", "cost", "raw_payload"],
}

# ---------------------------
# Utility: PostgreSQL Connect
# ---------------------------
def connect_postgres():
    while True:
        try:
            conn = psycopg2.connect(**POSTGRES_CONFIG)
            conn.autocommit = True
            print("✔ Connected to Postgres.")
            return conn
        except Exception as e:
            print("⏳ Waiting for Postgres:", e)
            time.sleep(3)

# ---------------------------
# Consumer Main
# ---------------------------
def main():
    print("Starting consumer...")
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    dlq = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    conn = connect_postgres()
    cur = conn.cursor()

    print("⏳ Waiting for messages...")

    for msg in consumer:
        record = msg.value
        table = record.get("table")

        if table not in TABLE_COLUMNS:
            print("❌ Unknown table, sending to DLQ:", record)
            dlq.send(DLQ_TOPIC, record)
            continue

        try:
            cols = TABLE_COLUMNS[table]
            values = [record.get(c) for c in cols]

            col_names = ",".join(cols)
            placeholders = ",".join(["%s"] * len(cols))

            cur.execute(
                f"INSERT INTO raw.{table} ({col_names}) VALUES ({placeholders});",
                values
            )

            print("✔ Inserted:", record)

        except Exception as e:
            print("❌ Insert error → DLQ:", e)
            dlq.send(DLQ_TOPIC, record)

if __name__ == "__main__":
    main()
