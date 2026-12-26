with source as (

    select * from {{ source('eurostat', 'eurostat_nrg_cb_pem') }}

),

renamed as (

    select
        geo                                                 as country_code,
        siec                                                as fuel_code,
        --mixed units, must be filtered before aggregating
        unit                                                as unit_code,
        --first day as placeholder
        to_date(nullif(trim(time_period), ''), 'YYYY-MM')    as month,
        cast(nullif(trim(obs_value), '') as numeric)        as obs_value,
        nullif(trim(obs_flag), '')                          as obs_flag,
        _loaded_at

    from source

)

select * from renamed