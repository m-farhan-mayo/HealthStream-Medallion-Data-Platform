{{
  config(
    materialized = 'table',
    unique_key = 'Vital_ID'
    )
}}
WITH silver AS(
    SELECT *  FROM raw.vitals
),
cleaned AS(
        SELECT
            'VIT-' || regexp_replace(vital_id, '[^0-9]', '', 'g')::VARCHAR AS Vital_ID,
            'PAT-' || regexp_replace(patient_id, '[^0-9]', '','g')::VARCHAR AS Patient_ID,
            CASE WHEN heart_rate ~ '^\d+$'
                    THEN heart_rate::NUMERIC
                    ELSE NULL
                END AS Heart_Rate,
            CASE WHEN bp ~ '^\d+/\d+$'
                THEN bp::VARCHAR
                ELSE NULL
                END AS Blood_Pressure,
            recorded_at AS Recorded_AT
        FROM
            silver
            WHERE vital_id IS NOT NULL
),
Duplication AS(
    SELECT *,
        ROW_NUMBER() OVER(PARTITION BY vital_id ORDER BY recorded_at DESC) AS Dedup
        FROM cleaned
),
filtered AS(
    SELECT
    Vital_ID,
    Patient_ID,
    Heart_Rate,
    Blood_Pressure,
    Recorded_AT
    FROM Duplication
    WHERE
    Dedup = 1 AND vital_id !='VIT-' AND patient_id != 'PAT-'
)

{% if is_incremental() %}

SELECT * FROM filtered


{% else %}
  SELECT s.* 
  FROM filtered s
  WHERE NOT EXISTS ( 
    SELECT 1 FROM {{ this}} t 
  WHERE t.Vital_ID = s.Vital_ID
  ) 
{% endif %}