-- Fails if an officer row has neither a person name nor a business name.
-- Both being null indicates a structurally empty record from LATERAL VIEW EXPLODE.
select ein, tax_year, form_type, title_txt
from {{ ref('enr_affiliate_officer') }}
where person_nm is null
  and business_name is null
