{#
  expand_transaction_type(col)
  Maps IRS Schedule R Part V transaction type codes to full descriptions.
  Covers codes A–S plus DUES; includes legacy codes 1C, 1D, and S.
  Returns NULL for unrecognized codes. Matching is case-insensitive (UPPER applied).
#}
{% macro expand_transaction_type(col) %}
CASE UPPER({{ col }})
    WHEN 'A'    THEN 'Receipt of Interest, Annuities, Royalties, or Rent from Controlled Entity'
    WHEN 'B'    THEN 'Gift, Grant, or Capital Contribution to Other Organization'
    WHEN 'C'    THEN 'Gift, Grant, or Capital Contribution from Other Organization'
    WHEN '1C'   THEN 'Gift, Grant, or Capital Contribution from Controlling Organization (Legacy)'
    WHEN 'D'    THEN 'Loans or Loan Guarantees to Other Organization'
    WHEN '1D'   THEN 'Loans or Loan Guarantees to Controlled Organization (Legacy)'
    WHEN 'E'    THEN 'Loans or Loan Guarantees from Other Organization'
    WHEN 'I'    THEN 'Exchange of Assets with Other Organization'
    WHEN 'J'    THEN 'Lease of Facilities, Equipment, or Other Assets to Other Organization'
    WHEN 'K'    THEN 'Lease of Facilities, Equipment, or Other Assets from Other Organization'
    WHEN 'L'    THEN 'Performance of Services or Membership Solicitations for Other Organization'
    WHEN 'M'    THEN 'Performance of Services or Membership Solicitations by Other Organization'
    WHEN 'N'    THEN 'Sharing of Facilities, Equipment, Mailing Lists, Other Assets, or Paid Employees'
    WHEN 'O'    THEN 'Other Transfer of Cash or Property to Other Organization'
    WHEN 'P'    THEN 'Other Transfer of Cash or Property from Other Organization'
    WHEN 'Q'    THEN 'Loans or Loan Guarantees (Part V-B)'
    WHEN 'R'    THEN 'Sale or Exchange of Assets (Part V-B)'
    WHEN 'S'    THEN 'Transfer from Other Organization (Legacy)'
    WHEN 'DUES' THEN 'Membership Dues'
    ELSE NULL
END
{% endmacro %}
