
      
        delete from "hospital_db"."silver"."daily_admissions" as DBT_INTERNAL_DEST
        where (Admission_Date, Department) in (
            select distinct Admission_Date, Department
            from "daily_admissions__dbt_tmp135558586326" as DBT_INTERNAL_SOURCE
        );

    

    insert into "hospital_db"."silver"."daily_admissions" ("admission_date", "department", "dailyadmission")
    (
        select "admission_date", "department", "dailyadmission"
        from "daily_admissions__dbt_tmp135558586326"
    )
  