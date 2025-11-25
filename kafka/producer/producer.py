import json
import time
import random
import string
from datetime import datetime, timedelta
from uuid import uuid4
from kafka import KafkaProducer

# ---------------------------
# Kafka Config
# ---------------------------
KAFKA_BROKER = "kafka:9092"
TOPIC = "hospital_raw_data"

# ---------------------------
# Helper Functions
# ---------------------------
def rand_str(min_len=3, max_len=15):
    length = random.randint(min_len, max_len)
    return ''.join(random.choices(string.ascii_letters + string.digits, k=length))

def rand_name():
    first = ''.join(random.choices(string.ascii_letters, k=random.randint(3, 8)))
    last = ''.join(random.choices(string.ascii_letters, k=random.randint(4, 10)))
    return f"{first} {last}"

def rand_id():
    return uuid4().hex

def rand_date():
    start = datetime(1990, 1, 1)
    end = datetime(2030, 12, 31)
    delta = end - start
    days = random.randint(0, delta.days)
    return (start + timedelta(days=days)).strftime("%Y-%m-%d")

# ---------------------------
# Record Generators
# ---------------------------
def gen_patient():
    return {
        "table": "patients",
        "patient_id": rand_id(),
        "name": rand_name(),
        "age": random.randint(1, 99),
        "gender": random.choice(["M", "F", "O"]),
        "admission_date": rand_date()
    }

def gen_doctor():
    return {
        "table": "doctors",
        "doctor_id": rand_id(),
        "name": rand_name(),
        "department": random.choice(["Cardiology", "ER", "ICU", "Orthopedic"]),
        "experience_years": random.randint(0, 40)
    }

def gen_admission():
    return {
        "table": "admissions",
        "admission_id": rand_id(),
        "patient_id": rand_id(),
        "doctor_id": rand_id(),
        "reason": random.choice(["Fever", "Flu", "Accident", "Heart Pain"]),
        "admission_date": rand_date()
    }

def gen_vitals():
    return {
        "table": "vitals",
        "vital_id": rand_id(),
        "patient_id": rand_id(),
        "heart_rate": random.randint(40, 150),
        "bp": f"{random.randint(90, 160)}/{random.randint(60, 100)}",
        "recorded_at": rand_date()
    }

def gen_procedure():
    return {
        "table": "procedures",
        "procedure_id": rand_id(),
        "patient_id": rand_id(),
        "procedure_name": random.choice(["MRI", "CT Scan", "Surgery", "X-Ray"]),
        "cost": round(random.uniform(100, 50000), 2)
    }

GENERATORS = [gen_patient, gen_doctor, gen_admission, gen_vitals, gen_procedure]

# ---------------------------
# Producer Main
# ---------------------------
def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=3
    )

    print("🚀 Producer started...")

    while True:
        gen = random.choice(GENERATORS)
        record = gen()

        # add raw payload copy
        record["raw_payload"] = json.dumps(record)

        producer.send(TOPIC, value=record)
        producer.flush()

        print("SENT:", record)
        time.sleep(random.uniform(0.3, 1.2))

if __name__ == "__main__":
    main()
