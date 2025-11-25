
      
        
        
        delete from "hospital_db"."silver"."patients" as DBT_INTERNAL_DEST
        where (Patient_ID) in (
            select distinct Patient_ID
            from "patients__dbt_tmp134600278536" as DBT_INTERNAL_SOURCE
        );

    

    insert into "hospital_db"."silver"."patients" ("patient_id", "name", "age", "gender", "admission_date", "valid_from", "valid_to", "is_current")
    (
        select "patient_id", "name", "age", "gender", "admission_date", "valid_from", "valid_to", "is_current"
        from "patients__dbt_tmp134600278536"
    )
  