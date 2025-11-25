{{
  config(
    materialized = 'table',
    unique_key = 'Admission_ID'
    )
}}
WITH silver AS(
    SELECT * FROM raw.admissions
),
cleaned AS(
        SELECT
                'ADM-' || regexp_replace(admission_id,'[^0-9]', '', 'g')::VARCHAR AS Admission_ID,
                'PAT-' || regexp_replace(patient_id,'[^0-9]', '', 'g')::VARCHAR AS Patient_ID,
                'DOD-' || regexp_replace(doctor_id, '[^0-9]', '', 'g')::VARCHAR AS Doctor_ID,
                CASE WHEN reason IN ('Fever','Accident','Heart Pain','Flu')
                THEN reason
                ELSE NULL
                END AS Reason,
                CASE 
                WHEN admission_date ~ '^\d{4}-\d{2}-\d{2}$'
                THEN admission_date::DATE
                ELSE NULL
                END AS Admission_Date
        FROM
            silver
            WHERE admission_id IS NOT NULL
),
Duplication AS(
    SELECT *,
    ROW_NUMBER() OVER(PARTITION BY admission_id ORDER BY admission_date DESC) AS Dedup
    FROM cleaned
),
filtered AS(
    SELECT
    Admission_ID,
    Patient_ID,
    Doctor_ID,
    Reason,
    Admission_Date
    FROM Duplication
    WHERE
    Dedup = 1 AND admission_id != 'ADM-' AND patient_id != 'PAT-' AND doctor_id !='DOC-'
)
{% if is_incremental() %}

SELECT * FROM filtered
{% else %}
  SELECT s.*
  FROM filtered s
  WHERE NOT EXISTS(
    SELECT 1 FROM {{ this }} t 
    WHERE t.Admission_ID = s.Admission_ID
  )
{% endif %}
