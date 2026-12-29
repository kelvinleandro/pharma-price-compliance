{% snapshot snp_cmed_prices %}

{{
    config(
        target_schema=env_var('FABRIC_SCHEMA_SNAPSHOTS', 'snapshots_cmed'),
        unique_key='ean',
        strategy='timestamp',
        updated_at='reference_timestamp',
        hard_deletes='invalidate',
    )
}}

select
    ean,
    substancia,
    laboratorio,
    produto,
    apresentacao,
    classe_terapeutica,
    tipo_produto,
    regime_preco,
    pf_sem_impostos,
    pf_17,
    pf_18,
    pf_20,
    pf_22,
    pmc_17,
    pmc_18,
    pmc_20,
    pmc_22,
    restricao_hospitalar,
    reference_month,
    reference_date,
    cast(reference_date as datetime2(6)) as reference_timestamp,
    is_active
from {{ source('bronze_cmed', 'raw_cmed_prices') }}

{% endsnapshot %}
