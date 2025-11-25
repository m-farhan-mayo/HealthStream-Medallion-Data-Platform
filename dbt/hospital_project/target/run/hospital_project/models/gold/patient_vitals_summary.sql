
      
        
        
        delete from "hospital_db"."silver"."patient_vitals_summary" as DBT_INTERNAL_DEST
        where (Patient_ID) in (
            select distinct Patient_ID
            from "patient_vitals_summary__dbt_tmp135558614527" as DBT_INTERNAL_SOURCE
        );

    

    insert into "hospital_db"."silver"."patient_vitals_summary" ("patient_id", "lates_heartrate", "latest_bloodpressure", "lates_recorded_at")
    (
        select "patient_id", "lates_heartrate", "latest_bloodpressure", "lates_recorded_at"
        from "patient_vitals_summary__dbt_tmp135558614527"
    )
  