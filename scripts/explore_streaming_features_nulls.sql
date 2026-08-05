-- =========================================================================
-- Purpose: pre-check for Task 3.4 — confirm actual NULL counts 
-- in int_spotify_track_base's audio feature columns before designing imputation logic
-- Scope: read-only, against ANALYTICS.INTERMEDIATE
-- How to run: snowsql -c svcconn -f scripts/explore_streaming_features_nulls.sql 
-- =========================================================================

SELECT
    COUNT_IF(danceability IS NULL) AS null_danceability,
    COUNT_IF(energy IS NULL) AS null_energy,
    COUNT_IF(loudness IS NULL) AS null_loudness,
    COUNT_IF(speechiness IS NULL) AS null_speechiness,
    COUNT_IF(acousticness IS NULL) AS null_acousticness,
    COUNT_IF(instrumentalness IS NULL) AS null_instrumentalness,
    COUNT_IF(liveness IS NULL) AS null_liveness,
    COUNT_IF(valence IS NULL) AS null_valence,
    COUNT_IF(tempo IS NULL) AS null_tempo,
    COUNT_IF(track_key IS NULL) AS null_key,
    COUNT_IF(track_mode IS NULL) AS null_mode,
    COUNT_IF(time_signature IS NULL) AS null_time_signature,
    COUNT_IF(track_genre IS NULL) AS null_genre,
    COUNT(*) AS total_rows
FROM ANALYTICS.INTERMEDIATE.int_spotify_track_base;