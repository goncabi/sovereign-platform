with source as (

    select * from {{ source('eurostat', 'eurostat_nrg_ind_id') }}

),

renamed as (

    select
        geo                                                 as country_code,
        siec                                                as fuel_code,
        cast(nullif(trim(time_period), '') as integer)      as year,
        cast(nullif(trim(obs_value), '') as numeric)          as obs_value,
        nullif(trim(obs_flag), '')                         as obs_flag,
        _loaded_at

    from source

)

select * from renamed