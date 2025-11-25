
      
  
    

  create  table "hospital_db"."silver"."doctor_performance"
  
  
    as
  
  (
    
WITH patients_count AS (
    SELECT
        Doctor_ID,
        COUNT(DISTINCT patient_id) AS total_patients
    FROM "hospital_db"."silver"."admission"
    GROUP BY Doctor_ID
),

total_procedure AS (
    SELECT
        Procedure_ID,
        COUNT(*) AS total_procedures
    FROM "hospital_db"."silver"."procedures"
    GROUP BY Procedure_ID
)

SELECT
    d.Doctor_ID,
    d.name,
    d.department,
    d.experience_years,
    COALESCE(pc.total_patients,0) AS total_patients,
    COALESCE(tp.total_procedures,0) AS total_procedures,
    CASE WHEN COALESCE(pc.total_patients,0) > 0 
         THEN COALESCE(tp.total_procedures,0)::NUMERIC / COALESCE(pc.total_patients,1)
         ELSE 0
    END AS avg_procedure_per_patient
FROM "hospital_db"."silver"."doctors" d
LEFT JOIN patients_count pc ON pc.Doctor_ID = d.Doctor_ID
LEFT JOIN total_procedure tp ON tp.Procedure_ID = d.Doctor_ID
  );
  
  