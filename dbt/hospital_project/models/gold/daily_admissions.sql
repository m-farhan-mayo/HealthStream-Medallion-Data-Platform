{{
  config(
    materialized = 'incremental',
    unique_key = ['Admission_Date', 'Department']
    )
}}
SELECT
    Admission_Date,
    d.Department,
    COUNT(a.Admission_ID) AS DailyAdmission
FROM {{ ref('admission') }} a
LEFT JOIN {{ ref('doctors') }} d
  ON a.Doctor_ID = d.Doctor_ID
GROUP BY Admission_Date, d.Department
