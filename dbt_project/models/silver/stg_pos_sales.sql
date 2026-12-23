with raw_sales as (
    select * from {{ source('bronze_cmed', 'raw_pos_sales') }}
),

staged as (
    select
        trim(sale_id) as sale_id,
        cast(sale_timestamp as timestamp) as sale_timestamp,
        cast(sale_date as date) as sale_date,
        trim(store_id) as store_id,
        upper(trim(store_state)) as store_state,
        cast(icms_rate as int64) as icms_rate,
        trim(ean) as ean,
        cast(quantity as int64) as quantity,
        cast(unit_sale_price as numeric) as unit_sale_price
    from raw_sales
    qualify row_number() over (
        partition by trim(sale_id)
        order by cast(sale_timestamp as timestamp) desc
    ) = 1
)

select * from staged
