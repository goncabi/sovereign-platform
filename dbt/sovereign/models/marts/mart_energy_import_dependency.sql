with dependency as (

    select * from {{ ref('stg_eurostat__nrg_ind_id') }}

),

final as (

    select
        country_code,
        country_code = 'EU27_2020'      as is_aggregate,
        case fuel_code
            when 'TOTAL' then 'Total energy'
            when 'G3000' then 'Natural gas'
            when 'O4000XBIO' then 'Oil and petroleum products (excluding biofuel portion)'
            when 'C0000X0350-0370' then 'Solid fossil fuels'
        end                             as fuel_name,
        year,
        obs_value as import_dependency_pct
    from dependency
    where fuel_code in ('G3000', 'O4000XBIO', 'C0000X0350-0370', 'TOTAL')
    and obs_value is not null

)

select * from final