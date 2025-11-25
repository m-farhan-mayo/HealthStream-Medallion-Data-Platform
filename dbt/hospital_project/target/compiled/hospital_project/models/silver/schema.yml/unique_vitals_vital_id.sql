
    
    

select
    vital_id as unique_field,
    count(*) as n_records

from "hospital_db"."silver"."vitals"
where vital_id is not null
group by vital_id
having count(*) > 1


