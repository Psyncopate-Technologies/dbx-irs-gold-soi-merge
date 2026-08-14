-- ============================================================================
-- dim_form_type
-- ----------------------------------------------------------------------------
-- Two-row reference dimension for Form 990 vs Form 990-EZ.
-- Carries gross receipts bounds and indicator flags for which Parts of
-- the return each form type produces.
--
-- Materialization: table (inherited from gold: folder default in dbt_project.yml)
-- Schema: gold
-- Tags: gold, irs
-- ============================================================================
{{ 
    config(
        tags=['gold', 'dim', 'form_type'],
        schema='gold'
    )
}}

SELECT
    form_type,
    form_type_label,
    gross_receipts_min_amt,
    gross_receipts_max_amt,
    has_part_viii_ind,
    has_part_ix_ind,
    has_part_x_ind,
    has_schedule_a_ind,
    CURRENT_TIMESTAMP() AS _gold_processed_at
FROM (
    VALUES
        ('990',   'Form 990',     200000,   CAST(NULL AS BIGINT), TRUE,  TRUE,  TRUE,  TRUE),
        ('990EZ', 'Form 990-EZ',  0,199999,FALSE, FALSE, FALSE, FALSE)
) AS t(
    form_type,
    form_type_label,
    gross_receipts_min_amt,
    gross_receipts_max_amt,
    has_part_viii_ind,
    has_part_ix_ind,
    has_part_x_ind,
    has_schedule_a_ind
)