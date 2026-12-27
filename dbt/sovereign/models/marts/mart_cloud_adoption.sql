with cloud as (

    select * from {{ ref('stg_eurostat__isoc_cicce_use') }}

),

final as (

    select
        country_code,
        country_code = 'EU27_2020'                  as is_aggregate,
        case indicator_code
            when 'E_CC' then 'Any cloud services'
            when 'E_CC_PEM' then 'E-mail'
            when 'E_CC_PFIL' then 'File storage'
            when 'E_CC_PDB' then 'Database hosting'
            when 'E_CC_PCPU' then 'Computing power'
        end                                         as service_name,
        case size_class_code
            when 'GE10' then 'All (10 or more employees)'
            when '10-249' then 'SMEs (10-249 employees)'
            when 'GE250' then 'Large (250 or more employees)'
        end                             as size_class_name,
        year,
        obs_value as enterprises_pct
    from cloud
    where unit_code = 'PC_ENT'
    and indicator_code in ('E_CC', 'E_CC_PEM', 'E_CC_PFIL', 'E_CC_PDB', 'E_CC_PCPU')
    and size_class_code in ('GE10', '10-249', 'GE250')
    and obs_value is not null

)

select * from final