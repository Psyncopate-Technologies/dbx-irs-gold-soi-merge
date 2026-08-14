{#
  title_case(col)
  Title-cases an IRS officer title with two refinements over plain INITCAP:
    1. Connector words (and, or, of, the, in, for, to, at, by) are kept lowercase
       when they do not appear at the start of the string.
    2. Known executive / org abbreviations are restored to ALL CAPS after INITCAP
       lowercases their interior letters (e.g. INITCAP("VP") → "Vp" → "VP").

  Regex engine: Java (Spark SQL).
  (?<=\\S) is a fixed-length lookbehind that anchors small-word replacement to
  non-leading positions — "Of Counsel" is left as-is while "Board of Directors"
  becomes "Board of Directors".
#}
{% macro title_case(col) %}
{%- set ns = namespace(result='INITCAP(' ~ col ~ ')') -%}

{%- set small_words = ['And', 'Or', 'Of', 'The', 'In', 'For', 'To', 'At', 'By'] -%}
{%- for word in small_words -%}
    {%- set ns.result = "REGEXP_REPLACE(" ~ ns.result ~ ", '(?<=\\\\S) " ~ word ~ "\\\\b', ' " ~ word.lower() ~ "')" -%}
{%- endfor -%}

{%- set abbrevs = [
    ('Vp',   'VP'),
    ('Svp',  'SVP'),
    ('Evp',  'EVP'),
    ('Ceo',  'CEO'),
    ('Cfo',  'CFO'),
    ('Coo',  'COO'),
    ('Cao',  'CAO'),
    ('Cio',  'CIO'),
    ('Cso',  'CSO'),
    ('Cdo',  'CDO'),
    ('Hcs',  'HCS'),
    ('Tcis', 'TCIS'),
    ('Lac',  'LAC'),
    ('It',   'IT')
] -%}
{%- for (from_word, to_word) in abbrevs -%}
    {%- set ns.result = "REGEXP_REPLACE(" ~ ns.result ~ ", '\\\\b" ~ from_word ~ "\\\\b', '" ~ to_word ~ "')" -%}
{%- endfor -%}
{{ ns.result }}
{%- endmacro %}
