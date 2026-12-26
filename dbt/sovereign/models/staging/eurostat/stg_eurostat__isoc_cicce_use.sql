with source as (

    select * from {{ source('eurostat', 'eurostat_isoc_cicce_use') }}

),

renamed as (

    select
        geo                                                 as country_code,
        size_emp                                            as size_class_code,
        nace_r2                                             as industry_code,
        indic_is                                            as indicator_code,
        unit                                                as unit_code,
        cast(nullif(trim(time_period), '') as integer)      as year,
        cast(nullif(trim(obs_value), '') as numeric)        as obs_value,
        nullif(trim(obs_flag), '')                          as obs_flag,
        _loaded_at

    from source

)

select * from renamed