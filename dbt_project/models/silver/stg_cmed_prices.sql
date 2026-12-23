with snapshot_source as (
    select * from {{ ref('snp_cmed_prices') }}
),

staged as (
    select
        dbt_scd_id,
        trim(ean) as ean,
        trim(substancia) as substancia,
        trim(laboratorio) as laboratorio,
        trim(produto) as produto,
        trim(apresentacao) as apresentacao,
        trim(classe_terapeutica) as classe_terapeutica,
        trim(tipo_produto) as tipo_produto,
        trim(regime_preco) as regime_preco,
        cast(pf_sem_impostos as numeric) as pf_sem_impostos,
        cast(pf_17 as numeric) as pf_17,
        cast(pf_18 as numeric) as pf_18,
        cast(pf_20 as numeric) as pf_20,
        cast(pf_22 as numeric) as pf_22,
        cast(pmc_17 as numeric) as pmc_17,
        cast(pmc_18 as numeric) as pmc_18,
        cast(pmc_20 as numeric) as pmc_20,
        cast(pmc_22 as numeric) as pmc_22,
        cast(restricao_hospitalar as bool) as restricao_hospitalar,
        reference_month,
        reference_date,
        cast(is_active as bool) as is_active,
        dbt_valid_from,
        case
            when dbt_valid_to is null then null
            else least(
                dbt_valid_to,
                cast(date_add(reference_date, interval 1 month) as timestamp)
            )
        end as dbt_valid_to,
        dbt_valid_to is null as is_current_version
    from snapshot_source
)

select * from staged
