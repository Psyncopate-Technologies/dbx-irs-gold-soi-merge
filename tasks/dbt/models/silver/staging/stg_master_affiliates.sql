{{
    config(
        materialized = 'table',
        schema       = 'silver',
    )
}}

select
    regexp_replace(ein_raw, '-', '')   as affiliate_ein,
    hfhi_partner_id,
    entity_communication_name          as affiliate_name,
    preferred_state                        as affiliate_state,
    affiliate_type,
    website,
    form_type,
    true                               as is_active,  -- keeping this to accommodate deaffiliated affiliates in future
    date('2020-01-01')                 as valid_from,
    cast(null as date)                 as valid_to,
    current_timestamp()                as _silver_processed_at

from {{ source('bronze', 'hfhi_affiliate_data') }}
