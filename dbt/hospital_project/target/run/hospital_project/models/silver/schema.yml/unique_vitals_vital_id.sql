
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

select
    vital_id as unique_field,
    count(*) as n_records

from "hospital_db"."silver"."vitals"
where vital_id is not null
group by vital_id
having count(*) > 1



  
  
      
    ) dbt_internal_test