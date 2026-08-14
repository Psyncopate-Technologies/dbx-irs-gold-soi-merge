-- Fails if prior_tax_year != tax_year - 1 for any row in dim_date.
-- The prior_tax_year convenience column is used in YoY join logic across rpt_* models;
-- a drift here would silently break year-over-year calculations everywhere.
select
    tax_year,
    prior_tax_year,
    tax_year - 1 as expected_prior_tax_year
from {{ ref('dim_date') }}
where prior_tax_year != tax_year - 1
