{{ config(materialized='table') }}

{% set icms_rates = [17, 18, 20, 22] %}

with cmed_versions as (
    select * from {{ ref('stg_cmed_prices') }}
),

unpivoted as (
    {% for rate in icms_rates %}
    select
        concat(dbt_scd_id, '-', '{{ rate }}') as cmed_icms_version_id,
        dbt_scd_id,
        ean,
        substancia,
        laboratorio,
        produto,
        apresentacao,
        classe_terapeutica,
        tipo_produto,
        regime_preco,
        restricao_hospitalar,
        reference_month,
        reference_date,
        cast({{ rate }} as bigint) as icms_rate,
        pf_sem_impostos,
        pf_{{ rate }} as pf_applicable,
        pmc_{{ rate }} as pmc_applicable,
        dbt_valid_from,
        dbt_valid_to,
        is_current_version
    from cmed_versions
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
)

select * from unpivoted
