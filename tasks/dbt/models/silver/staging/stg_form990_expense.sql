{{ config(materialized='view') }}

with source as (
    select * from {{ source('bronze', 'form_990_raw') }}
),

renamed as (
    select
        -- Identifiers
        ein,
        cast(tax_year as int)                                                                                               as tax_year,
        cast(tax_period_end as date)                                                                                        as tax_period_end,
        cast('990' as string)                                                                                               as form_type,

        -- Part IX — Statement of Functional Expenses (TotalFunctionalExpensesGrp)
        cast(get_json_object(return_data, '$.IRS990.TotalFunctionalExpensesGrp.TotalAmt') as double)                       as total_functional_expenses_total_amt,
        cast(get_json_object(return_data, '$.IRS990.TotalFunctionalExpensesGrp.ProgramServicesAmt') as double)             as total_functional_expenses_prog_amt,
        cast(get_json_object(return_data, '$.IRS990.TotalFunctionalExpensesGrp.ManagementAndGeneralAmt') as double)        as total_functional_expenses_mg_amt,
        cast(get_json_object(return_data, '$.IRS990.TotalFunctionalExpensesGrp.FundraisingAmt') as double)                 as total_functional_expenses_fr_amt,

        -- Audit trailer
        _source_file,
        _ingested_at                                                                                                        as _bronze_ingested_at,
        _run_id,
        _schema_version                                                                                                     as _bronze_schema_version,
        current_timestamp()                                                                                                 as _silver_processed_at

    from source
)

select * from renamed
