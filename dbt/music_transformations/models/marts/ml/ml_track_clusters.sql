-- ================================================================
-- ml_track_clusters.sql
-- Sources: dim_track, int_track_matched, int_streaming_features,
-- int_sales_by_region
-- Purpose: Feature table for K-means clustering of tracks by audio
-- profile, per TDD Section 7.4. Clustering inputs are the five audio
-- feature columns (danceability, energy, tempo, valence,
-- acousticness); dominant_region and revenue_concentration_index
-- are NOT clustering inputs - they ride along as context columns for
-- post-hoc interpretation (e.g. "does cluster 3 skew toward a
-- specific region?"), per Task 5.1 planning discussion.
-- Grain: one row per track, restricted to the intersection of
-- matched tracks (is_matched = true, per int_track_matched) AND
-- tracks with sales history (present in int_sales_by_region) - all
-- four joins are plain JOIN, not LEFT JOIN, unlike
-- fact_track_performance's design. This is deliberate: the failure
-- criteria requires zero NULLs in every feature column, so only
-- tracks satisfying both conditions can appear here. Expected row
-- count is meaningfully smaller than int_track_matched's 933 matched
-- tracks, since not every matched track also has sales history
-- (int_sales_by_region itself only covers 1,984 of 3,503 total
-- Chinook tracks).
-- Materialized as table (not view/incremental) per TDD Section 7.4,
-- via dbt_project.yml's marts.ml config.
-- cluster_id is a placeholder (NULL) at dbt-build time - populated
-- later by the Python clustering script (Task 5.2/5.3), not by
-- this model.
-- IMPORTANT: re-running `dbt run --select ml_track_clusters` will
-- overwrite this table entirely (table materialization = CREATE OR
-- REPLACE), resetting cluster_id back to NULL for every row, since
-- this model's SELECT always produces CAST(NULL AS INTEGER). The
-- Python clustering script (Task 5.2/5.3) must be re-run after any
-- dbt rebuild of this model to repopulate cluster_id.
-- ================================================================

SELECT
    dt.track_key,
    sf.danceability,
    sf.energy,
    sf.tempo,
    sf.valence,
    sf.acousticness,
    sf.track_genre,
    sr.dominant_region,
    sr.revenue_concentration_index,
    CAST(NULL AS INTEGER) AS cluster_id
FROM {{ ref('dim_track') }} dt
JOIN {{ ref('int_track_matched') }} m 
    ON dt.track_id = m.chinook_track_id 
    AND m.is_matched = TRUE
JOIN {{ ref('int_streaming_features') }} sf
    ON m.spotify_track_id = sf.track_id
JOIN {{ ref('int_sales_by_region') }} sr
    ON dt.track_id = sr.track_id