-- Fails if is_latest_year_indicator is inconsistent with each affiliate's own
-- MAX(tax_year). is_latest_year_indicator is PER-AFFILIATE: exactly one TRUE
-- row per ein (the affiliate's most recent filed year), regardless of the
-- dataset-wide max. Validated on rpt_affiliate_scorecard (sample rpt_*).
SELECT ein, tax_year, is_latest_year_indicator
FROM (
    SELECT
        ein,
        tax_year,
        is_latest_year_indicator,
        MAX(tax_year) OVER (PARTITION BY ein) AS affiliate_max_ty
    FROM {{ ref('rpt_affiliate_scorecard') }}
) sub
WHERE (is_latest_year_indicator = TRUE  AND tax_year <> affiliate_max_ty)
   OR (is_latest_year_indicator = FALSE AND tax_year =  affiliate_max_ty)
   OR  is_latest_year_indicator IS NULL
