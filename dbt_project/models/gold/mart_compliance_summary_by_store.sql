with fact_sales as (
    select * from {{ ref('fct_sales_price_compliance') }}
),

aggregated as (
    select
        concat(sale_month, '-', store_id) as store_month_sk,
        sale_month,
        store_id,
        store_state,
        icms_rate,
        count(*) as total_sales,
        sum(quantity) as total_units_sold,
        cast(round(sum(total_sale_amount), 2) as decimal(18, 2)) as total_revenue,
        sum(case when is_above_pmc = 1 then 1 else 0 end) as above_pmc_sales_count,
        cast(
            round(
                cast(sum(case when is_above_pmc = 1 then 1 else 0 end) as float)
                / nullif(count(*), 0),
                4
            ) as decimal(18, 4)
        ) as above_pmc_rate,
        cast(
            round(
                sum(case when is_above_pmc = 1 then price_diff_vs_pmc * quantity else 0 end),
                2
            ) as decimal(18, 2)
        ) as total_overcharge_amount,
        sum(case when is_discontinued_ean = 1 then 1 else 0 end) as discontinued_ean_sales_count,
        cast(round(avg(gross_margin_vs_pf_pct), 4) as decimal(18, 4)) as avg_gross_margin_vs_pf_pct
    from fact_sales
    group by
        concat(sale_month, '-', store_id),
        sale_month,
        store_id,
        store_state,
        icms_rate
)

select * from aggregated
