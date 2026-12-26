with source as (

    select * from {{ source('entsoe', 'entsoe_actual_generation') }}

),

renamed as (

    select
        zone                                                                    as country_code,
        psr_type                                                                as production_type_code,
        direction,
        -- ENTSO-E gives no timestamp per value, only its position in the period
        -- time = start + (position - 1) * resolution; position 1 is the period start
        cast(period_start as timestamptz)
            + (cast(position as integer) - 1) * cast(resolution as interval)
                                                                                as measured_at,
        cast(period_start as timestamptz)                                       as period_start,
        cast(period_end as timestamptz)                                         as period_end,
        cast(resolution as interval)                                            as resolution,
        cast(nullif(trim(position), '') as integer)                             as position,
        cast(nullif(trim(quantity), '') as numeric)                             as quantity_mw,
        _loaded_at

    from source

)

select * from renamed