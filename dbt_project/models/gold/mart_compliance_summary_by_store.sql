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
        round(sum(total_sale_amount), 2) as total_revenue,
        countif(is_above_pmc) as above_pmc_sales_count,
        round(safe_divide(countif(is_above_pmc), count(*)), 4) as above_pmc_rate,
        round(
            sum(case when is_above_pmc then price_diff_vs_pmc * quantity else 0 end),
            2
        ) as total_overcharge_amount,
        countif(is_discontinued_ean) as discontinued_ean_sales_count,
        round(avg(gross_margin_vs_pf_pct), 4) as avg_gross_margin_vs_pf_pct
    from fact_sales
    group by 1, 2, 3, 4, 5
)

select * from aggregated
