-- Unit test for the title_case macro against known inputs.
-- Returns rows (fails) if the macro produces unexpected output.
--
-- Rules verified:
--   1. Connector words (and, or, of, etc.) are lowercased in non-initial position.
--   2. "Of" at the start of a string is NOT lowercased (e.g. "Of Counsel").
--   3. Known abbreviations (VP, SVP, CEO, CFO, COO, CAO, CIO) are restored to ALL CAPS.
--   4. Regular title-casing applies to all other words.
SELECT *
FROM (
    SELECT
        {{ title_case("'AREA VP, EUROPE AND MIDDLE EAST'") }}  AS area_vp,
        {{ title_case("'PRESIDENT AND CEO'") }}                AS president_ceo,
        {{ title_case("'VP OF STRATEGY'") }}                   AS vp_strategy,
        {{ title_case("'OF COUNSEL'") }}                       AS of_counsel,
        {{ title_case("'CHIEF EXECUTIVE OFFICER'") }}          AS chief_exec,
        {{ title_case("'SVP - INTEGRATED PROGRAMS'") }}        AS svp_programs,
        {{ title_case("'VP - CHIEF INFORMATION OFFICER'") }}   AS vp_cio,
        {{ title_case("'DIRECTOR OF IT'") }}                   AS dir_of_it,
        {{ title_case("'VICE PRESIDENT'") }}                   AS vice_president,
        {{ title_case("'BOARD OF DIRECTORS'") }}               AS board_of_directors
) t
WHERE area_vp           != 'Area VP, Europe and Middle East'
   OR president_ceo     != 'President and CEO'
   OR vp_strategy       != 'VP of Strategy'
   OR of_counsel        != 'Of Counsel'
   OR chief_exec        != 'Chief Executive Officer'
   OR svp_programs      != 'SVP - Integrated Programs'
   OR vp_cio            != 'VP - Chief Information Officer'
   OR dir_of_it         != 'Director of IT'
   OR vice_president    != 'Vice President'
   OR board_of_directors != 'Board of Directors'
