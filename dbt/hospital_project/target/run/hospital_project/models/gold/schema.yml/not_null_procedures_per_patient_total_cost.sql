
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select total_cost
from "hospital_db"."silver"."procedures_per_patient"
where total_cost is null



  
  
      
    ) dbt_internal_test