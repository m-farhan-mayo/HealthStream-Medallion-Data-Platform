CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS patients_raw (
    patient_id TEXT,
    name TEXT,
    age TEXT,
    gender TEXT,
    admission_date TEXT,
    _ingested_at TIMESTAMP DEFAULT NOW(),
    _batch_id TEXT
);
CREATE TABLE IF NOT EXISTS doctors_raw (
    doctor_id TEXT,
    name TEXT,
    department TEXT,
    experience_years TEXT,
    _ingested_at TIMESTAMP DEFAULT NOW(),
    _batch_id TEXT
);
CREATE TABLE IF NOT EXISTS admissions_raw (
    admission_id TEXT,
    patient_id TEXT,
    doctor_id TEXT,
    reason TEXT,
    admission_date TEXT,
    _ingested_at TIMESTAMP DEFAULT NOW(),
    _batch_id TEXT
);
CREATE TABLE IF NOT EXISTS vitals_raw (
    vital_id TEXT,
    patient_id TEXT,
    heart_rate TEXT,
    bp TEXT,
    recorded_at TEXT,
    _ingested_at TIMESTAMP DEFAULT NOW(),
    _batch_id TEXT
);
CREATE TABLE IF NOT EXISTS procedures_raw (
    procedure_id TEXT,
    patient_id TEXT,
    procedure_name TEXT,
    cost TEXT,
    _ingested_at TIMESTAMP DEFAULT NOW(),
    _batch_id TEXT
);
