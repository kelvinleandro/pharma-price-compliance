{{
    config(
        severity='warn',
        store_failures=true,
        schema=env_var('BQ_DATASET_AUDIT', 'audit_cmed'),
    )
}}

select
    sale_id,
    sale_date,
    sale_month,
    store_id,
    store_state,
    icms_rate,
    ean,
    quantity,
    unit_sale_price,
    total_sale_amount
from {{ ref('fct_sales_price_compliance') }}
where is_discontinued_ean is true
