-- =====================================================================
-- Purpose — this verifies Task 2.3's acceptance criteria: 
-- that normalize_track_name() produces identical output 
-- for the same real-world track across Chinook and Spotify
-- Scope — read-only, queries against ANALYTICS.STAGING 
-- (not RAW, this time — worth noting the distinction, 
-- since it's checking staging-layer output, not Bronze)
-- What it covers — the join-based match check, the match-count check, 
-- and a targeted artist lookup
-- How to run it — same 
-- snowsql -c svcconn -f scripts/verify_normalize_track_name.sql pattern
-- =====================================================================

-- Direct comparison join between normalized staging views
SELECT
    ct.track_name        AS chinook_track_name,
    ct.track_name_normalized AS chinook_normalized,
    st.track_name         AS spotify_track_name,
    st.track_name_normalized AS spotify_normalized,
    st.artist_name_normalized AS spotify_artist_normalized
FROM ANALYTICS.STAGING.stg_chinook_tracks ct
JOIN ANALYTICS.STAGING.stg_spotify_tracks st
    ON ct.track_name_normalized = st.track_name_normalized
LIMIT 20;

-- Targeted verification for a specific known artist
SELECT track_name, track_name_normalized
FROM ANALYTICS.STAGING.stg_chinook_tracks
WHERE track_name_normalized ILIKE '%mraz%'
   OR track_name ILIKE '%mraz%';

-- Count how many real matches first check finds
SELECT COUNT(*) AS match_count
FROM ANALYTICS.STAGING.stg_chinook_tracks ct
JOIN ANALYTICS.STAGING.stg_spotify_tracks st
    ON ct.track_name_normalized = st.track_name_normalized;