
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

with all_values as (

    select
        product_id as value_field,
        count(*) as n_records

    from `project-07361b20-6c8d-4869-804`.`analytics`.`stg_trades`
    group by product_id

)

select *
from all_values
where value_field not in (
    'BTC-USD','ETH-USD','SOL-USD','XRP-USD','DOGE-USD','ADA-USD','AVAX-USD'
)



  
  
      
    ) dbt_internal_test