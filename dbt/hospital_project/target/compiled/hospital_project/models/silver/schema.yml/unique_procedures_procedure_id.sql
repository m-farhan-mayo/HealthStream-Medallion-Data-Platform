
    
    

select
    procedure_id as unique_field,
    count(*) as n_records

from "hospital_db"."silver"."procedures"
where procedure_id is not null
group by procedure_id
having count(*) > 1


