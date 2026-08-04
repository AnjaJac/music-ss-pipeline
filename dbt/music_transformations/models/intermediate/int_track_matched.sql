-- ================================================================
-- int_track_matched.sql
-- Sources: int_chinook_track_artist, int_spotify_track_base
-- Purpose: Entity resolution between Chinook and Spotify tracks, per
-- TDD Section 5.2. Joins on normalized track_name (broad candidate
-- match), then computes match_confidence based on whether
-- artist_name_normalized also matches: 'exact' (both track and artist
-- match) or 'track_name_only' (track matches, artist doesn't or is
-- NULL on either side). Every Chinook track appears exactly once in
-- the output (matched or not), via LEFT JOIN. When a Chinook track
-- has multiple candidate Spotify matches, the best-confidence match
-- is kept deterministically (exact > track_name_only, then lowest
-- spotify_track_id as a tie-break).
-- ================================================================

WITH candidates AS (
    SELECT 
        c.track_id AS chinook_track_id,
        s.track_id AS spotify_track_id,
        CASE
            WHEN c.track_name_normalized = s.track_name_normalized AND c.artist_name_normalized = s.artist_name_normalized
                THEN 'exact'
            WHEN s.track_id IS NOT NULL
                THEN 'track_name_only'
            ELSE NULL
        END AS match_confidence
    FROM {{ ref('int_chinook_track_artist') }} AS c
    LEFT JOIN {{ ref('int_spotify_track_base') }} AS s
        ON c.track_name_normalized = s.track_name_normalized
)

SELECT 
    chinook_track_id,
    spotify_track_id,
    match_confidence,
    CASE WHEN spotify_track_id IS NOT NULL THEN TRUE ELSE FALSE END AS is_matched
FROM candidates
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY chinook_track_id
        ORDER BY 
            CASE match_confidence
                WHEN 'exact' THEN 1
                WHEN 'track_name_only' THEN 2
                ELSE 3
            END,
            spotify_track_id
    ) = 1