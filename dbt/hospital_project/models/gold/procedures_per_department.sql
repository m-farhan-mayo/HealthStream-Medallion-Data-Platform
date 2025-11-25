{{
  config(
    materialized = 'table' 
    )
}}
WITH dept_Proced AS(
    SELECT
    d.Department,
    p.Procedure_Name,
    COUNT(*) AS Total_Procedure
    FROM {{ ref('procedures') }} p 
    JOIN {{ ref('doctors') }} d 
    ON p.Procedure_ID = d.Doctor_ID
    GROUP BY d.Department , p.Procedure_Name
),
ranked_procedure AS(
    SELECT *,
    ROW_NUMBER() OVER (PARTITION BY Department ORDER BY Total_Procedure DESC ) as rank
    FROM dept_Proced
)
SELECT * FROM ranked_procedure WHERE rank <= 5