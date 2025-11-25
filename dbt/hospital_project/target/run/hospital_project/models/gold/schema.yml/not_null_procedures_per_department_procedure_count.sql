
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select procedure_count
from "hospital_db"."silver"."procedures_per_department"
where procedure_count is null



  
  
      
    ) dbt_internal_test