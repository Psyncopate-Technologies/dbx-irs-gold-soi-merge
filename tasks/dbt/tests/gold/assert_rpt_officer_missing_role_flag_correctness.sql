-- Fails if has_missing_role_classification_indicator is computed incorrectly.
-- Case 1: flag is FALSE but all six role indicators are blank/false (should be TRUE).
-- Case 2: flag is TRUE but at least one role indicator is checked (should be FALSE).
SELECT ein, tax_year, officer_row_hash, has_missing_role_classification_indicator
FROM {{ ref('rpt_officer_detail') }}
WHERE
    -- Case 1: flag should be TRUE but isn't
    (
        has_missing_role_classification_indicator = FALSE
        AND COALESCE(is_officer_indicator,                          FALSE) = FALSE
        AND COALESCE(is_individual_trustee_or_director_indicator,   FALSE) = FALSE
        AND COALESCE(is_institutional_trustee_indicator,            FALSE) = FALSE
        AND COALESCE(is_key_employee_indicator,                     FALSE) = FALSE
        AND COALESCE(is_highest_compensated_employee_indicator,     FALSE) = FALSE
        AND COALESCE(is_former_officer_director_trustee_indicator,  FALSE) = FALSE
    )
    OR
    -- Case 2: flag should be FALSE but isn't
    (
        has_missing_role_classification_indicator = TRUE
        AND (
            COALESCE(is_officer_indicator,                          FALSE) = TRUE
            OR COALESCE(is_individual_trustee_or_director_indicator,  FALSE) = TRUE
            OR COALESCE(is_institutional_trustee_indicator,           FALSE) = TRUE
            OR COALESCE(is_key_employee_indicator,                    FALSE) = TRUE
            OR COALESCE(is_highest_compensated_employee_indicator,    FALSE) = TRUE
            OR COALESCE(is_former_officer_director_trustee_indicator, FALSE) = TRUE
        )
    )
