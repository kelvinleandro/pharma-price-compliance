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
        cast(pf_sem_impostos as decimal(18, 2)) as pf_sem_impostos,
        cast(pf_17 as decimal(18, 2)) as pf_17,
        cast(pf_18 as decimal(18, 2)) as pf_18,
        cast(pf_20 as decimal(18, 2)) as pf_20,
        cast(pf_22 as decimal(18, 2)) as pf_22,
        cast(pmc_17 as decimal(18, 2)) as pmc_17,
        cast(pmc_18 as decimal(18, 2)) as pmc_18,
        cast(pmc_20 as decimal(18, 2)) as pmc_20,
        cast(pmc_22 as decimal(18, 2)) as pmc_22,
        cast(restricao_hospitalar as bit) as restricao_hospitalar,
        reference_month,
        cast(reference_date as date) as reference_date,
        cast(is_active as bit) as is_active,
        cast(dbt_valid_from as datetime2(6)) as dbt_valid_from,
        case
            when dbt_valid_to is null then null
            when cast(dbt_valid_to as datetime2(6)) < cast(dateadd(month, 1, reference_date) as datetime2(6))
                then cast(dbt_valid_to as datetime2(6))
            else cast(dateadd(month, 1, reference_date) as datetime2(6))
        end as dbt_valid_to,
        cast(case when dbt_valid_to is null then 1 else 0 end as bit) as is_current_version
    from snapshot_source
)

select * from staged
