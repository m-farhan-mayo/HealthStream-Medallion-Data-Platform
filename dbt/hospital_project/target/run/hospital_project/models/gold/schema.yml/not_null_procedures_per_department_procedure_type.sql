
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select procedure_type
from "hospital_db"."silver"."procedures_per_department"
where procedure_type is null



  
  
      
    ) dbt_internal_test