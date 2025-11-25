{{
  config(
    materialized = 'incremental',
    unique_key = 'Patient_ID'
    )
}}
WITH LatestAdmission AS (
    SELECT 
        a.Patient_ID,
        MAX(a.Admission_Date::DATE) AS LatestAdmission_Date,
        COUNT(*) AS TotalAdmission,
        MAX(a.Admission_ID) AS Current_AdmissionID
    FROM {{ ref('admission') }} a
    GROUP BY a.Patient_ID
)

SELECT 
    p.Patient_ID,
    p.Name,
    p.Age,
    p.Gender,
    ls.LatestAdmission_Date,
    ls.TotalAdmission,
    ls.Current_AdmissionID,
    CASE
        WHEN ls.LatestAdmission_Date = CURRENT_DATE THEN 'ACTIVE' 
        ELSE 'INACTIVE' 
    END AS Active_Status
FROM {{ ref('patients') }} p
LEFT JOIN LatestAdmission ls
ON p.Patient_ID = ls.Patient_ID
