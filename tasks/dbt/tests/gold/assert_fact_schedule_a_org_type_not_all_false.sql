{{ config(severity='warn') }}
-- Fails if any fact_filing_schedule_a_support row has all nine org_type_*
-- indicators FALSE or NULL. Every Schedule A filer must belong to at least
-- one IRS-defined org type. An all-false row indicates a missing XML field
-- mapping in stg_form990_schedule_a.
select
    ein,
    tax_year,
    form_type
from {{ ref('fact_filing_schedule_a_support') }}
where COALESCE(org_type_church_ind,          false) = false
  and COALESCE(org_type_school_ind,          false) = false
  and COALESCE(org_type_hospital_ind,        false) = false
  and COALESCE(org_type_agri_research_ind,   false) = false
  and COALESCE(org_type_govt_unit_ind,       false) = false
  and COALESCE(org_type_public_170_ind,      false) = false
  and COALESCE(org_type_public_509_ind,      false) = false
  and COALESCE(org_type_supporting_org_ind,  false) = false
  and COALESCE(org_type_public_safety_ind,   false) = false
