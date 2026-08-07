-- ======================================================================
-- dim_track.sql
-- Sources: int_chinook_track_artist, stg_chinook_tracks, int_track_matched
--  int_spotify_track_base
-- Purpose: Creates a single, unified track dimension table with one row 
-- per track_key, combining Chinook and Spotify data.
-- This model is the final destination for track-level data, and is used
-- as a source for the fact tables in marts.analytics (streaming and sales).
-- Grain: one row per track_key (track_id for Chinook)
-- Columns: track_key, track_id, track_name, artist_name, album_name,
-- genre_name, duration_ms, explicit_flag, unit_price, is_matched_to_streaming
-- Implementation: We join the Chinook track data to the Spotify track data via the int_track_matched
-- table, which contains the mapping between Chinook track_id and Spotify track_id.
-- We also join to the int_spotify_track_base table to get the explicit_flag for Spotify 
-- tracks.
-- ======================================================================



SELECT
    {{ dbt_utils.generate_surrogate_key(['ct.track_id']) }} AS track_key,
    ct.track_id,
    ct.track_name,
    ct.artist_name,
    ct.album_title AS album_name,
    ct.genre_name,
    t.milliseconds AS duration_ms,
    s.track_explicit AS explicit_flag,
    t.unit_price,
    m.is_matched AS is_matched_to_streaming
FROM {{ ref('int_chinook_track_artist') }} ct
JOIN {{ ref('stg_chinook_tracks') }} t ON ct.track_id = t.track_id
LEFT JOIN {{ ref('int_track_matched') }} m ON ct.track_id = m.chinook_track_id
LEFT JOIN {{ ref('int_spotify_track_base') }} s ON m.spotify_track_id = s.track_id