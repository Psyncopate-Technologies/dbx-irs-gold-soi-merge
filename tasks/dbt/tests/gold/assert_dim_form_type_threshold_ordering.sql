-- Fails if any form_type has gross_receipts_min_amt > gross_receipts_max_amt.
SELECT form_type, gross_receipts_min_amt, gross_receipts_max_amt
FROM {{ ref('dim_form_type') }}
WHERE gross_receipts_min_amt IS NOT NULL
  AND gross_receipts_max_amt IS NOT NULL
  AND gross_receipts_min_amt > gross_receipts_max_amt
