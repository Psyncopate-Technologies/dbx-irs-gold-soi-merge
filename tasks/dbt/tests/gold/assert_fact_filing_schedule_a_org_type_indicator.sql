-- Fails if any Schedule A row has all org_type indicators FALSE.
-- Every filing should establish public charity status via at least one path.
SELECT
    ein, tax_year, form_type, affiliate_name,
    org_type_school_ind,
    org_type_hospital_ind,
    org_type_agri_research_ind,
    org_type_public_170_ind,
    org_type_public_509_ind,
    org_type_church_ind,
    org_type_govt_unit_ind,
    org_type_supporting_org_ind,
    org_type_public_safety_ind
FROM {{ ref('fact_filing_schedule_a_support') }}
WHERE COALESCE(org_type_school_ind, FALSE)         = FALSE
  AND COALESCE(org_type_hospital_ind, FALSE)        = FALSE
  AND COALESCE(org_type_agri_research_ind, FALSE)   = FALSE
  AND COALESCE(org_type_public_170_ind, FALSE)      = FALSE
  AND COALESCE(org_type_public_509_ind, FALSE)      = FALSE
  AND COALESCE(org_type_church_ind, FALSE)          = FALSE
  AND COALESCE(org_type_govt_unit_ind, FALSE)       = FALSE
  AND COALESCE(org_type_supporting_org_ind, FALSE)  = FALSE
  AND COALESCE(org_type_public_safety_ind, FALSE)   = FALSE