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

        -- Part VIII Line 1 — Contributions
        cast(get_json_object(return_data, '$.IRS990.GovernmentGrantsAmt') as double)                                       as government_grants_amt,
        cast(get_json_object(return_data, '$.IRS990.TotalContributionsAmt') as double)                                     as total_contributions_amt,

        -- Part VIII Line 2 — Program service revenue
        cast(get_json_object(return_data, '$.IRS990.TotalProgramServiceRevenueAmt') as double)                             as total_program_service_revenue_amt,

        -- Part VIII Line 3 — Investment income (col A total revenue)
        cast(get_json_object(return_data, '$.IRS990.InvestmentIncomeGrp.TotalRevenueColumnAmt') as double)                 as investment_income_amt,

        -- Part VIII Line 6 — Net rental income / (loss)
        cast(get_json_object(return_data, '$.IRS990.NetRentalIncomeOrLossGrp.TotalRevenueColumnAmt') as double)             as net_rental_income_loss_amt,

        -- Part VIII Line 7 — Net gain / (loss) on sale of assets
        cast(get_json_object(return_data, '$.IRS990.NetGainOrLossInvestmentsGrp.TotalRevenueColumnAmt') as double)          as net_gain_loss_sale_of_assets_amt,

        -- Part VIII Line 8 — Net income from fundraising events
        cast(get_json_object(return_data, '$.IRS990.NetIncmFromFundraisingEvtGrp.TotalRevenueColumnAmt') as double)         as net_income_fundraising_events_amt,

        -- Part VIII Line 9 — Net income from gaming
        cast(get_json_object(return_data, '$.IRS990.NetIncomeFromGamingGrp.TotalRevenueColumnAmt') as double)               as net_income_gaming_amt,

        -- Part VIII Line 12 — Total revenue
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.TotalRevenueGrp.TotalRevenueColumnAmt'),
            get_json_object(return_data, '$.IRS990.CYTotalRevenueAmt')
        ) as double)                                                                                                        as total_revenue_column_amt,

        -- Audit trailer
        _source_file,
        _ingested_at                                                                                                        as _bronze_ingested_at,
        _run_id,
        _schema_version                                                                                                     as _bronze_schema_version,
        current_timestamp()                                                                                                 as _silver_processed_at

    from source
)

select * from renamed
