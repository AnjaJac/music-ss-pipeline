-- ================================================================
-- int_spotify_track_base.sql
-- Source: stg_spotify_tracks
-- Purpose: Deduplicate Spotify tracks to true one-row-per-track_id
-- grain. stg_spotify_tracks contains ~24,259 exact duplicate rows
-- (confirmed via full row-level comparison in Task 2.4 investigation
-- - same track_id, identical values across every column, differing
-- only in source_row_index). This model is the single, shared source
-- of deduped Spotify data for int_track_matched and
-- int_streaming_features, avoiding duplicated dedup logic.
-- Tie-break: lowest source_row_index kept (deterministic; since
-- duplicates are confirmed identical, the specific row kept doesn't
-- affect data values, only reproducibility of which row "wins").
-- ================================================================

SELECT *
FROM {{ ref('stg_spotify_tracks') }} 
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY track_id
    ORDER BY source_row_index
) = 1