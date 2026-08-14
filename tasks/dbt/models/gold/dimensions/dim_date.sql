-- ============================================================================
-- Gold: dim_date
-- ============================================================================
-- Tax-year grain date dimension. Used by every rpt_ and v_ consumer to slice by year and for year-over-year comparisons.
-- Covers the tax_year range declared in dbt_project.yml vars.
-- ============================================================================
{{ 
    config(
        tags=['gold', 'dim', 'date'],
        schema='gold'
    )
}}

SELECT
    y.tax_year AS tax_year,
    (y.tax_year - 1) AS prior_tax_year,
    CURRENT_TIMESTAMP() AS _gold_processed_at
FROM (
       SELECT EXPLODE(SEQUENCE(2000,2100)) AS tax_year
     ) y

ORDER BY y.tax_year