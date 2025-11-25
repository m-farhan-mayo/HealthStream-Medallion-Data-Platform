{{ config(
    materialized = 'incremental',
    unique_key = 'Patient_ID',
    post_hook=[
    "
        UPDATE {{ this }} tgt
        SET Valid_To = CURRENT_TIMESTAMP,
            Is_Current = FALSE
        FROM {{ this }} src
        WHERE tgt.Patient_ID = src.Patient_ID
          AND tgt.Is_Current = TRUE
          AND src.Valid_From > tgt.Valid_From;
    "
    ]
) }}

WITH base AS (
    SELECT * FROM raw.patients
),

cleaned AS (
    SELECT 
        'PAT-' || regexp_replace(patient_id, '[^0-9]', '', 'g') AS Patient_ID,
        trim(regexp_replace(name, '[^A-Za-z\\s]', '', 'g')) AS Name,
        
        CASE 
            WHEN regexp_replace(age, '[^0-9]', '', 'g') ~ '^[0-9]+$'
                THEN regexp_replace(age, '[^0-9]', '', 'g')::int
            ELSE NULL 
        END AS Age,

        CASE WHEN gender IN ('M', 'F') THEN gender ELSE 'UNKNOWN' END AS Gender,

        CASE 
            WHEN admission_date ~ '^\d{4}-\d{2}-\d{2}$' 
                THEN admission_date::DATE
        ELSE NULL
        END AS Admission_Date,

        CURRENT_TIMESTAMP AS Record_Loaded_TS
    FROM base
    WHERE patient_id IS NOT NULL
),

dedup AS (
    SELECT *,
    ROW_NUMBER() OVER (PARTITION BY Patient_ID ORDER BY Admission_Date DESC) AS rn
    FROM cleaned
),

filtered AS (
    SELECT * 
    FROM dedup
    WHERE rn = 1 
      AND Patient_ID != 'PAT-'
      AND Age IS NOT NULL
)

-- INITIAL FULL LOAD
{% if not is_incremental() %}

SELECT 
    Patient_ID,
    Name,
    Age,
    Gender,
    Admission_Date,
    CURRENT_TIMESTAMP AS Valid_From,
    NULL::timestamp AS Valid_To,
    TRUE AS Is_Current
FROM filtered

-- INCREMENTAL SCD2 LOAD
{% else %}

SELECT 
    f.Patient_ID,
    f.Name,
    f.Age,
    f.Gender,
    f.Admission_Date,
    CURRENT_TIMESTAMP AS Valid_From,
    NULL::timestamp AS Valid_To,
    TRUE AS Is_Current
FROM filtered f
LEFT JOIN {{ this }} t
  ON t.Patient_ID = f.Patient_ID AND t.Is_Current = TRUE
WHERE 
    -- Only insert new version when data changed
    t.Patient_ID IS NULL
    OR (
        (t.Name IS DISTINCT FROM f.Name) OR
        (t.Age IS DISTINCT FROM f.Age) OR
        (t.Gender IS DISTINCT FROM f.Gender) OR
        (t.Admission_Date IS DISTINCT FROM f.Admission_Date)
    )

{% endif %}
