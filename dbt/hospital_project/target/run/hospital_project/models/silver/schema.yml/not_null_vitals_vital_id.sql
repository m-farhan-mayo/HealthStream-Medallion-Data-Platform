
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select vital_id
from "hospital_db"."silver"."vitals"
where vital_id is null



  
  
      
    ) dbt_internal_test