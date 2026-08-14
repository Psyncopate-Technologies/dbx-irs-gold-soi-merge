{{ config(materialized='view') }}

with source as (
    select * from {{ source('bronze', 'form_990_raw') }}
),

renamed as (
    select
        -- Identifiers
        ein,
        cast(tax_year as int)                                                                                                       as tax_year,
        cast(tax_period_end as date)                                                                                                as tax_period_end,
        cast('990' as string)                                                                                                       as form_type,

        -- Part X Assets (Column B = EOY)
        -- L1
        cast(get_json_object(return_data, '$.IRS990.CashNonInterestBearingGrp.EOYAmt') as double)                                  as cash_non_interest_bearing_eoy_amt,
        -- L2
        cast(get_json_object(return_data, '$.IRS990.SavingsAndTempCashInvstGrp.EOYAmt') as double)                                 as savings_and_temp_cash_eoy_amt,
        -- L3
        cast(get_json_object(return_data, '$.IRS990.PledgesAndGrantsReceivableGrp.EOYAmt') as double)                              as pledges_and_grants_receivable_eoy_amt,
        -- L4
        cast(get_json_object(return_data, '$.IRS990.AccountsReceivableGrp.EOYAmt') as double)                                      as accounts_receivable_eoy_amt,
        -- L5
        cast(get_json_object(return_data, '$.IRS990.ReceivablesFromOfficersEtcGrp.EOYAmt') as double)                              as receivables_from_officers_eoy_amt,
        -- L6
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.RcvblFromDisqualifiedPrsnGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.ReceivablesFromDisqualifiedGrp.EOYAmt')
        ) as double)                                                                                                                as rcvbl_from_disqualified_prsn_eoy_amt,
        -- L7
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.OtherNotesLoansReceivableNetGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.OthNotesLoansReceivableNetGrp.EOYAmt')
        ) as double)                                                                                                                as oth_notes_loans_receivable_eoy_amt,
        -- L8
        cast(get_json_object(return_data, '$.IRS990.InventoriesForSaleOrUseGrp.EOYAmt') as double)                                 as inventories_sale_or_use_eoy_amt,
        -- L9
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.PrepaidExpensesDefrdChargesGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.PrepaidExpensesAndDeferredGrp.EOYAmt')
        ) as double)                                                                                                                as prepaid_expenses_deferred_eoy_amt,
        -- L10c (net of accumulated depreciation)
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.LandBldgEquipBasisNetGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.LandBldgEquipCostOrOtherBssGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.LandBuildingEquipmentBasisGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.PropertyPlantEquipmentNetGrp.EOYAmt')
        ) as double)                                                                                                                as land_bldg_equip_net_eoy_amt,
        -- L11
        cast(get_json_object(return_data, '$.IRS990.InvestmentsPubTradedSecGrp.EOYAmt') as double)                                 as investments_pub_traded_sec_eoy_amt,
        -- L12
        cast(get_json_object(return_data, '$.IRS990.InvestmentsOtherSecuritiesGrp.EOYAmt') as double)                              as investments_other_securities_eoy_amt,
        -- L13
        cast(get_json_object(return_data, '$.IRS990.InvestmentsProgramRelatedGrp.EOYAmt') as double)                               as investments_program_related_eoy_amt,
        -- L14
        cast(get_json_object(return_data, '$.IRS990.IntangibleAssetsGrp.EOYAmt') as double)                                        as intangible_assets_eoy_amt,
        -- L15
        cast(get_json_object(return_data, '$.IRS990.OtherAssetsTotalGrp.EOYAmt') as double)                                        as other_assets_total_eoy_amt,
        -- L16
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.TotalAssetsGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.TotalAssetsEOYAmt'),
            get_json_object(return_data, '$.IRS990.TotalAssetsEndOfYearAmt')
        ) as double)                                                                                                                as total_assets_eoy_amt,

        -- Part X Liabilities
        -- L17
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.AccountsPayableAccrExpnssGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.AccountsPayableAccruedExpnssGrp.EOYAmt')
        ) as double)                                                                                                                as accounts_payable_accrued_eoy_amt,
        -- L18
        cast(get_json_object(return_data, '$.IRS990.GrantsPayableGrp.EOYAmt') as double)                                           as grants_payable_eoy_amt,
        -- L19
        cast(get_json_object(return_data, '$.IRS990.DeferredRevenueGrp.EOYAmt') as double)                                         as deferred_revenue_eoy_amt,
        -- L20
        cast(get_json_object(return_data, '$.IRS990.TaxExemptBondLiabilitiesGrp.EOYAmt') as double)                                as tax_exempt_bond_liab_eoy_amt,
        -- L21
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.EscrowAccountLiabilityGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.EscrowOrCustodialAccountLiabGrp.EOYAmt')
        ) as double)                                                                                                                as escrow_account_liab_eoy_amt,
        -- L22
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.LoansFromOfficersDirectorsGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.LoansFromOfficersEtcGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.LoansAndOtherPayablesGrp.EOYAmt')
        ) as double)                                                                                                                as loans_from_officers_eoy_amt,
        -- L23
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.MortgNotesPyblScrdInvstPropGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.MortgagesAndOtherNotesPayGrp.EOYAmt')
        ) as double)                                                                                                                as mortg_notes_secured_eoy_amt,
        -- L24
        cast(get_json_object(return_data, '$.IRS990.UnsecuredNotesLoansPayableGrp.EOYAmt') as double)                               as unsecured_notes_loans_eoy_amt,
        -- L25
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.OtherLiabilitiesGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.OtherLiabilitiesTotalGrp.EOYAmt')
        ) as double)                                                                                                                as other_liabilities_eoy_amt,
        -- L26
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.TotalLiabilitiesGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.TotalLiabilitiesEOYAmt'),
            get_json_object(return_data, '$.IRS990.TotalLiabilitiesEndOfYearAmt')
        ) as double)                                                                                                                as total_liabilities_eoy_amt,

        -- Part X Net Assets
        -- L27 — Without donor restriction (post-ASU 2016-14) / Unrestricted (pre-2019)
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.NoDonorRestrictionNetAssetsGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.NetAssetsWithoutDonorRestrictionGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.UnrestrNetAssetsOrFundBalancGrp.EOYAmt')
        ) as double)                                                                                                                as net_assets_no_donor_rest_eoy_amt,
        -- L28 — With donor restriction
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.DonorRestrictionNetAssetsGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.NetAssetsWithDonorRestrictionGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.TempRestrNetAssetsOrFundBal.EOYAmt')
        ) as double)                                                                                                                as net_assets_donor_rest_eoy_amt,
        -- L29
        cast(get_json_object(return_data, '$.IRS990.CapStockTrPrinCurrentFundsGrp.EOYAmt') as double)                              as cap_stk_tr_prin_current_funds_eoy_amt,
        -- L30
        cast(get_json_object(return_data, '$.IRS990.PaidInCapSurplusLandBldgGrp.EOYAmt') as double)                                as paid_in_cap_surplus_eoy_amt,
        -- L31
        cast(get_json_object(return_data, '$.IRS990.RetainedEarningsEndowBldgGrp.EOYAmt') as double)                               as retained_earnings_eoy_amt,
        -- L32
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.TotalNetAssetsFundBalanceGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.NetAssetsOrFundBalancesEOYAmt'),
            get_json_object(return_data, '$.IRS990.NetAssetsOrFundBalancesGrp.EOYAmt')
        ) as double)                                                                                                                as total_net_assets_fund_balance_eoy_amt,
        -- L33
        cast(coalesce(
            get_json_object(return_data, '$.IRS990.TotLiabNetAssetsFundBalanceGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.TotalLiabNetAssetsFundBalGrp.EOYAmt'),
            get_json_object(return_data, '$.IRS990.TotalLiabilitiesAndNetAssets.EOYAmt')
        ) as double)                                                                                                                as total_liab_net_assets_eoy_amt,

        -- Audit trailer
        _source_file,
        _ingested_at                                                                                                                as _bronze_ingested_at,
        _run_id,
        _schema_version                                                                                                             as _bronze_schema_version,
        current_timestamp()                                                                                                         as _silver_processed_at

    from source
)

select * from renamed
