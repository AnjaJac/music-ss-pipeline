-- ================================================================
-- int_chinook_track_artist.sql
-- Sources: stg_chinook_tracks, stg_chinook_albums, stg_chinook_artists,
-- stg_chinook_genres
-- Purpose: Joins Chinook's Tracks -> Albums -> Artists chain once,
-- attaching artist_name/artist_name_normalized to each track. Chinook's
-- schema guarantees a clean 1:1:1 relationship (every track has exactly
-- one album, every album exactly one artist), so this join should not
-- fan out or drop rows - grain stays one row per track_id.
-- This model exists so int_track_matched (Task 3.1) can reference
-- clean, artist-attached Chinook track data without embedding the
-- join itself, per TDD 5.1's no-joins-in-staging rule (this logic
-- belongs in the intermediate layer, not staging).
-- ================================================================

SELECT t.track_id,
       t.track_name,
       t.track_name_normalized,
       al.album_id,
       al.album_title,
       a.artist_id,
       a.artist_name,
       g.genre_id,
       g.genre_name,
       a.artist_name_normalized
FROM {{ ref('stg_chinook_tracks') }} AS t
JOIN {{ ref('stg_chinook_albums') }} AS al USING (album_id)
JOIN {{ ref('stg_chinook_genres') }} AS g USING (genre_id)
JOIN {{ ref('stg_chinook_artists') }} AS a USING (artist_id)