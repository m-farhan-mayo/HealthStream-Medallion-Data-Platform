{{
  config(
    materialized = 'incremental',
    unique_key = 'Patient_ID'
    )
}}
WITH Latest_Vitals AS(
    SELECT *,
    ROW_NUMBER() OVER (PARTITION BY Patient_ID ORDER BY Recorded_AT DESC ) AS rn
    FROM {{ ref('vitals') }}
)
SELECT 
    Patient_ID,
    Heart_Rate AS Lates_HeartRate,
    Blood_Pressure AS Latest_BloodPressure,
    Recorded_AT AS Lates_Recorded_AT
    FROM Latest_Vitals
    WHERE rn = 1