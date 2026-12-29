with raw_sales as (
    select * from {{ source('bronze_cmed', 'raw_pos_sales') }}
),

ranked as (
    select
        trim(sale_id) as sale_id,
        cast(sale_timestamp as datetime2(6)) as sale_timestamp,
        cast(sale_date as date) as sale_date,
        trim(store_id) as store_id,
        upper(trim(store_state)) as store_state,
        cast(icms_rate as bigint) as icms_rate,
        trim(ean) as ean,
        cast(quantity as bigint) as quantity,
        cast(unit_sale_price as decimal(18, 2)) as unit_sale_price,
        row_number() over (
            partition by trim(sale_id)
            order by cast(sale_timestamp as datetime2(6)) desc
        ) as row_num
    from raw_sales
),

staged as (
    select
        sale_id,
        sale_timestamp,
        sale_date,
        store_id,
        store_state,
        icms_rate,
        ean,
        quantity,
        unit_sale_price
    from ranked
    where row_num = 1
)

select * from staged
