
      
        
        
        delete from "hospital_db"."silver"."patient_summary" as DBT_INTERNAL_DEST
        where (Patient_ID) in (
            select distinct Patient_ID
            from "patient_summary__dbt_tmp135558651555" as DBT_INTERNAL_SOURCE
        );

    

    insert into "hospital_db"."silver"."patient_summary" ("patient_id", "name", "age", "gender", "latestadmission_date", "totaladmission", "current_admissionid", "active_status")
    (
        select "patient_id", "name", "age", "gender", "latestadmission_date", "totaladmission", "current_admissionid", "active_status"
        from "patient_summary__dbt_tmp135558651555"
    )
  