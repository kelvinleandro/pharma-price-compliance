{{ config(materialized='table') }}

with sales as (
    select * from {{ ref('stg_pos_sales') }}
),

cmed_history as (
    select * from {{ ref('int_cmed_prices_by_icms') }}
),

joined as (
    select
        sales.sale_id,
        sales.sale_timestamp,
        sales.sale_date,
        left(convert(varchar(10), sales.sale_date, 23), 7) as sale_month,
        sales.store_id,
        sales.store_state,
        sales.icms_rate,
        sales.ean,
        cmed_history.dbt_scd_id as medication_version_sk,
        cmed_history.produto,
        cmed_history.substancia,
        cmed_history.laboratorio,
        cmed_history.reference_month as cmed_reference_month,
        sales.quantity,
        sales.unit_sale_price,
        cast(round(sales.unit_sale_price * sales.quantity, 2) as decimal(18, 2)) as total_sale_amount,
        cmed_history.pf_applicable,
        cmed_history.pmc_applicable,
        cast(
            round(sales.unit_sale_price - cmed_history.pmc_applicable, 2) as decimal(18, 2)
        ) as price_diff_vs_pmc,
        cast(
            case
                when cmed_history.pmc_applicable is not null
                    and sales.unit_sale_price > cmed_history.pmc_applicable
                    then 1
                else 0
            end as bit
        ) as is_above_pmc,
        cast(case when cmed_history.ean is null then 1 else 0 end as bit) as is_discontinued_ean,
        cast(
            round(
                (sales.unit_sale_price - cmed_history.pf_applicable)
                / nullif(cmed_history.pf_applicable, 0),
                4
            ) as decimal(18, 4)
        ) as gross_margin_vs_pf_pct
    from sales
    left join cmed_history
        on sales.ean = cmed_history.ean
        and sales.icms_rate = cmed_history.icms_rate
        and cast(sales.sale_date as datetime2(6)) >= cmed_history.dbt_valid_from
        and (
            cast(sales.sale_date as datetime2(6)) < cmed_history.dbt_valid_to
            or cmed_history.dbt_valid_to is null
        )
)

select * from joined
