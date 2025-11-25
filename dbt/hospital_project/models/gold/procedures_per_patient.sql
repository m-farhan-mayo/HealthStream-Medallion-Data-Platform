{{
  config(
    materialized = 'incremental',
    unique_key = 'Patient_ID'
    )
}}
WITH procedure_agg AS(
    SELECT 
    Patient_ID,
    COUNT(*) AS Total_Procedure,
    SUM(Cost) As Total_Cost
    FROM {{ ref('procedures') }}
    GROUP BY Patient_ID
)
SELECT * FROM procedure_agg