with cmed_versions as (
    select * from {{ ref('stg_cmed_prices') }}
)

select
    dbt_scd_id as medication_version_sk,
    ean,
    substancia,
    laboratorio,
    produto,
    apresentacao,
    classe_terapeutica,
    tipo_produto,
    regime_preco,
    restricao_hospitalar,
    pf_sem_impostos,
    pf_17,
    pf_18,
    pf_20,
    pf_22,
    pmc_17,
    pmc_18,
    pmc_20,
    pmc_22,
    reference_month,
    reference_date,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    is_current_version
from cmed_versions
