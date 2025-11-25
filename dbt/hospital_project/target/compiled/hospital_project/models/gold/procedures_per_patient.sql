
WITH procedure_agg AS(
    SELECT 
    Patient_ID,
    COUNT(*) AS Total_Procedure,
    SUM(Cost) As Total_Cost
    FROM "hospital_db"."silver"."procedures"
    GROUP BY Patient_ID
)
SELECT * FROM procedure_agg