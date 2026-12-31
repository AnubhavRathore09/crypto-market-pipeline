
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select product_id
from `project-07361b20-6c8d-4869-804`.`analytics`.`stg_trades`
where product_id is null



  
  
      
    ) dbt_internal_test