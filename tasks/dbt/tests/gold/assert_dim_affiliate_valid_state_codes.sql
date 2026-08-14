-- Fails if affiliate_state is not a valid 2-letter US state/territory code.
-- Includes 50 states + DC + 5 territories.
SELECT ein, affiliate_state
FROM {{ ref('dim_affiliate') }}
WHERE affiliate_state IS NOT NULL
  AND affiliate_state NOT IN (
    'AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA','HI','ID','IL','IN','IA',
    'KS','KY','LA','ME','MD','MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ',
    'NM','NY','NC','ND','OH','OK','OR','PA','RI','SC','SD','TN','TX','UT','VT',
    'VA','WA','WV','WI','WY','DC','PR','VI','GU','AS','MP'
  )
