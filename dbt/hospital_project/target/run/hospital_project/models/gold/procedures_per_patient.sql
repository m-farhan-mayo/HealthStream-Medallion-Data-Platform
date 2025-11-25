
      
        
        
        delete from "hospital_db"."silver"."procedures_per_patient" as DBT_INTERNAL_DEST
        where (Patient_ID) in (
            select distinct Patient_ID
            from "procedures_per_patient__dbt_tmp135600323935" as DBT_INTERNAL_SOURCE
        );

    

    insert into "hospital_db"."silver"."procedures_per_patient" ("patient_id", "total_procedure", "total_cost")
    (
        select "patient_id", "total_procedure", "total_cost"
        from "procedures_per_patient__dbt_tmp135600323935"
    )
  