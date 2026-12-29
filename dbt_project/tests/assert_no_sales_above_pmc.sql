{{
    config(
        severity='warn',
        store_failures=true,
        schema=env_var('FABRIC_SCHEMA_AUDIT', 'audit_cmed'),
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
    produto,
    cmed_reference_month,
    quantity,
    unit_sale_price,
    pmc_applicable,
    price_diff_vs_pmc,
    cast(round(price_diff_vs_pmc * quantity, 2) as decimal(18, 2)) as total_overcharge_amount
from {{ ref('fct_sales_price_compliance') }}
where is_above_pmc = 1
