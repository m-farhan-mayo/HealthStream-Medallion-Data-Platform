{{
  config(
    materialized = 'table',
    unique_key = 'Procedure_ID'
    )
}}
WITH silver AS (
    SELECT * FROM raw.procedures
),
cleaned AS(
        SELECT
            'PRO-' || regexp_replace(procedure_id, '[^0-9]', '', 'g')::VARCHAR AS Procedure_ID,
            'PAT-' || regexp_replace(patient_id, '[^0-9]', '', 'g')::VARCHAR AS Patient_ID,
            CASE WHEN procedure_name IN ('MRI','CT Scan','Surgery','X-Ray','Blood Test')
                THEN procedure_name
                ELSE NULL
                END AS Procedure_Name,
            CASE WHEN cost ~ '^\d+(\.\d+)?$'
                    THEN cost::NUMERIC
                    ELSE NULL
                END AS Cost
        FROM
            silver
            WHERE procedure_id IS NOT NULL
),
Duplication AS(
    SELECT *,
            ROW_NUMBER() OVER(PARTITION BY procedure_id ORDER BY procedure_id ASC) AS Dedup
            FROM cleaned
),
filtered AS(
    SELECT 
    Procedure_ID,
    Patient_ID,
    Procedure_Name,
    Cost
    FROM
    Duplication
    WHERE Dedup = 1 AND procedure_id != 'PRO-' AND patient_id != 'PAT-'
)

{% if is_incremental() %}
SELECT * FROM filtered

{% else %}
  SELECT s.* FROM filtered s
  WHERE NOT EXISTS ( SELECT 1 FROM {{ this }} t 
  WHERE t.Procedure_ID = s.Procedure_ID)
{% endif %} 