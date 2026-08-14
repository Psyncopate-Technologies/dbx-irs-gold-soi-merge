{{ config(severity='warn') }}
-- Directly tests the irs_bool macro against known IRS indicator values.
-- Returns rows (fails) if the macro misclassifies any input.
-- Truthy: 'X', '1', 'TRUE', 'YES', 'Y' and their lowercase variants.
-- Falsy:  empty string, null, any other value.
select *
from (
    select
        {{ irs_bool("'X'") }}     as x_upper,
        {{ irs_bool("'x'") }}     as x_lower,
        {{ irs_bool("'1'") }}     as one,
        {{ irs_bool("'TRUE'") }}  as true_upper,
        {{ irs_bool("'true'") }}  as true_lower,
        {{ irs_bool("'YES'") }}   as yes_upper,
        {{ irs_bool("'Y'") }}     as y_upper,
        {{ irs_bool("''") }}      as empty_string,
        {{ irs_bool("null") }}    as null_value,
        {{ irs_bool("'N'") }}     as n_value,
        {{ irs_bool("'FALSE'") }} as false_value
) t
where x_upper     = false
   or x_lower     = false
   or one         = false
   or true_upper  = false
   or true_lower  = false
   or yes_upper   = false
   or y_upper     = false
   or empty_string = true
   or null_value   = true
   or n_value      = true
   or false_value  = true
