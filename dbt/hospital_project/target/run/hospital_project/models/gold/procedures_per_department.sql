
  
    

  create  table "hospital_db"."silver"."procedures_per_department__dbt_tmp"
  
  
    as
  
  (
    
WITH dept_Proced AS(
    SELECT
    d.Department,
    p.Procedure_Name,
    COUNT(*) AS Total_Procedure
    FROM "hospital_db"."silver"."procedures" p 
    JOIN "hospital_db"."silver"."doctors" d 
    ON p.Procedure_ID = d.Doctor_ID
    GROUP BY d.Department , p.Procedure_Name
),
ranked_procedure AS(
    SELECT *,
    ROW_NUMBER() OVER (PARTITION BY Department ORDER BY Total_Procedure DESC ) as rank
    FROM dept_Proced
)
SELECT * FROM ranked_procedure WHERE rank <= 5
  );
  