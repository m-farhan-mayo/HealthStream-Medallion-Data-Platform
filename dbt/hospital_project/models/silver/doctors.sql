{{ 
  config(
    materialized = 'incremental',
    unique_key = 'Doctor_ID',
    post_hook = [
        "
        UPDATE {{ this }} tgt
        SET Valid_To = CURRENT_TIMESTAMP,
            Is_Current = FALSE
        FROM {{ this }} src
        WHERE tgt.Doctor_ID = src.Doctor_ID
          AND tgt.Is_Current = TRUE
          AND src.Valid_From > tgt.Valid_From;
        "
    ]
  )
}}

WITH silver AS (
    SELECT * FROM raw.doctors
),

cleaned AS (
    SELECT 
        'DOC-' || regexp_replace(doctor_id,'[^0-9]', '', 'g') AS Doctor_ID,
        trim(regexp_replace(name, '[^A-Za-z\s]', '', 'g')) AS Name,
        CASE WHEN department IN ('Cardiology','Orthopedic','ICU','ER', 'Neuro')
             THEN department
             ELSE NULL
        END AS Department,
        CASE WHEN experience_years ~ '^\d+$'
             THEN experience_years::NUMERIC 
             ELSE NULL 
        END AS Experience_Years,
        CURRENT_TIMESTAMP AS Record_Loaded_TS
    FROM silver
    WHERE doctor_id IS NOT NULL
),

dedup AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY Doctor_ID ORDER BY Doctor_ID ASC) AS rn
    FROM cleaned
),

filtered AS (
    SELECT *
    FROM dedup
    WHERE rn = 1
      AND Doctor_ID != 'DOC-'
)

-- INITIAL LOAD
{% if not is_incremental() %}
SELECT 
    Doctor_ID,
    Name,
    Department,
    Experience_Years,
    CURRENT_TIMESTAMP AS Valid_From,
    NULL::timestamp AS Valid_To,
    TRUE AS Is_Current
FROM filtered

-- INCREMENTAL LOAD
{% else %}
SELECT 
    f.Doctor_ID,
    f.Name,
    f.Department,
    f.Experience_Years,
    CURRENT_TIMESTAMP AS Valid_From,
    NULL::timestamp AS Valid_To,
    TRUE AS Is_Current
FROM filtered f
LEFT JOIN {{ this }} t
  ON t.Doctor_ID = f.Doctor_ID AND t.Is_Current = TRUE
WHERE t.Doctor_ID IS NULL
   OR (t.Name IS DISTINCT FROM f.Name
       OR t.Department IS DISTINCT FROM f.Department
       OR t.Experience_Years IS DISTINCT FROM f.Experience_Years)
{% endif %}
