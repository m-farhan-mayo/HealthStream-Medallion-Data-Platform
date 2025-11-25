
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select department_id
from "hospital_db"."silver"."procedures_per_department"
where department_id is null



  
  
      
    ) dbt_internal_test