
      
        
        
        delete from "hospital_db"."silver"."doctors" as DBT_INTERNAL_DEST
        where (Doctor_ID) in (
            select distinct Doctor_ID
            from "doctors__dbt_tmp134600220149" as DBT_INTERNAL_SOURCE
        );

    

    insert into "hospital_db"."silver"."doctors" ("doctor_id", "name", "department", "experience_years", "valid_from", "valid_to", "is_current")
    (
        select "doctor_id", "name", "department", "experience_years", "valid_from", "valid_to", "is_current"
        from "doctors__dbt_tmp134600220149"
    )
  