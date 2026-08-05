-- =========================================================================
-- Match-rate singular test.
-- Computing the current match rate from int_track_matches (matched_rows/total_rows)
-- Returns a row -- test fails -- if the match rate is below the floor of 20%
-- Retursn zero rows (test passes) otherwise
-- =========================================================================

SELECT 
    COUNT_IF(is_matched) AS matched_count,
    COUNT(*) AS total_count,
    COUNT_IF(is_matched) :: FLOAT / COUNT(*) AS match_rate
FROM {{ ref('int_track_matched') }}
HAVING COUNT_IF(is_matched) :: FLOAT / COUNT(*) < 0.2