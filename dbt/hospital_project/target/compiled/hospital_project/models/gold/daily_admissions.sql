
SELECT
    Admission_Date,
    d.Department,
    COUNT(a.Admission_ID) AS DailyAdmission
FROM "hospital_db"."silver"."admission" a
LEFT JOIN "hospital_db"."silver"."doctors" d
  ON a.Doctor_ID = d.Doctor_ID
GROUP BY Admission_Date, d.Department