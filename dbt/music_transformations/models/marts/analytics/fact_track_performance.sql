-- ================================================================
-- fact_track_performance.sql
-- Sources: dim_track, int_track_matched, int_streaming_features,
-- int_sales_by_track
-- Purpose: Fact table capturing one row per matched track, 
-- per TDD Section 6.3. Only matched tracks produce a row.
-- int_track_matched joins dim_track (INNER JOIN) on m.chinook_track_id = dt.track_id
-- also joins int_streaming_features (INNER JOIN), but joins 
-- m.spotify_track_id = sf.track_id, and int_sales_by_track 
-- with LEFT JOIN on ON m.chinook_track_id = st.track_id concious decision to not 
-- exclude tracks that have no sales, because int_sales_by_track contains 
-- only tracks that have been sold
-- Note: avg_danceability/avg_energy are direct pass-through aliases
-- of int_streaming_features' danceability/energy columns, not real
-- AVG() aggregations - int_streaming_features is already one row per
-- Spotify track_id (deduplicated in Task 3.0), so there's nothing to
-- average over. The "avg_" naming is required by the task's column
-- spec, but the underlying values are just imputed feature values,
-- not aggregates.
-- ====================================================================

SELECT 
    {{ dbt_utils.generate_surrogate_key(['dt.track_id', "'fact_track_performance'"]) }} AS track_performance_key,
    dt.track_key,
    st.total_revenue,
    st.total_units_sold,
    st.num_distinct_customers,
    sf.popularity AS streaming_popularity,
    sf.danceability AS avg_danceability,
    sf.energy AS avg_energy
FROM {{ ref('int_track_matched') }} m
JOIN {{ ref('dim_track') }} dt ON m.chinook_track_id = dt.track_id
JOIN {{ ref('int_streaming_features') }} sf ON m.spotify_track_id = sf.track_id
LEFT JOIN {{ ref('int_sales_by_track') }} st ON m.chinook_track_id = st.track_id
WHERE m.is_matched = TRUE