-- ================================================================
-- int_streaming_features.sql
-- Sources: int_spotify_track_base
-- Purpose: Cleaned/imputed audio features from Spotify data, feeding
-- ml_track_clusters (Task 5.1) downstream. Carries all audio feature
-- columns through (not just the five ml_track_clusters requires),
-- per Task 3.4 scope decision.
-- Imputation: continuous feature columns (danceability, energy,
-- loudness, speechiness, acousticness, instrumentalness, liveness,
-- valence, tempo) are imputed via genre-specific mean - a NULL value
-- is replaced with the average for that track's genre, via COALESCE
-- against a per-genre average computed in the genre_averages CTE.
-- track_key, track_mode, time_signature are carried through
-- unimputed (categorical/discrete values, not continuous features -
-- a "mean" is not conceptually meaningful for these).
-- Note: as of this build, int_spotify_track_base contains zero NULLs
-- across all audio feature columns (confirmed via
-- scripts/explore_streaming_features_nulls.sql) - this imputation
-- logic is currently defensive, not actively correcting real data,
-- but is required per Task 3.4's acceptance criteria and protects
-- against future data changes.
-- ================================================================

WITH genre_averages AS (
    SELECT 
        track_genre,
        AVG(danceability) AS avg_danceability,
        AVG(popularity) AS avg_popularity,
        AVG(energy) AS avg_energy,
        AVG(loudness) AS avg_loudness,
        AVG(speechiness) AS avg_speechiness,
        AVG(acousticness) AS avg_acousticness,
        AVG(instrumentalness) AS avg_instrumentalness,
        AVG(liveness) AS avg_liveness,
        AVG(valence) AS avg_valence,
        AVG(tempo) AS avg_tempo
    FROM {{ ref('int_spotify_track_base') }}
    GROUP BY track_genre
)
SELECT
    s.track_id,
    s.track_genre,
    COALESCE(s.danceability, g.avg_danceability) AS danceability,
    COALESCE(s.popularity, g.avg_popularity) AS popularity,
    COALESCE(s.energy, g.avg_energy) AS energy,
    COALESCE(s.loudness, g.avg_loudness) AS loudness,
    COALESCE(s.speechiness, g.avg_speechiness) AS speechiness,
    COALESCE(s.acousticness, g.avg_acousticness) AS acousticness,
    COALESCE(s.instrumentalness, g.avg_instrumentalness) AS instrumentalness,
    COALESCE(s.liveness, g.avg_liveness) AS liveness,
    COALESCE(s.valence, g.avg_valence) AS valence,
    COALESCE(s.tempo, g.avg_tempo) AS tempo,
    s.track_key,
    s.track_mode,
    s.time_signature
FROM {{ ref('int_spotify_track_base') }} s
JOIN genre_averages g ON s.track_genre = g.track_genre