-- ================================================================
-- fact_streaming_snapshot.sql
-- Sources: dim_track, int_track_matched, int_streaming_features,
-- dim_date
-- Purpose: Fact table capturing a snapshot of Spotify audio features
-- per matched track, per load date, per TDD Section 6.3. Only
-- matched tracks produce a row (INNER JOIN chain via
-- int_track_matched) - unmatched Chinook tracks have no streaming
-- data to snapshot. Audio features are NOT folded into dim_track
-- (Option B, explicitly rejected per Task 4.7's failure criteria) -
-- kept as a separate, append-only fact table specifically to
-- preserve the ability to track popularity/feature drift across
-- multiple future loads, even though this dataset is a single,
-- static extract today.
-- Materialized as incremental, not table - "append-only future
-- loads" is an explicit acceptance criterion, not a hypothetical:
-- each new run should add a new snapshot_date's worth of rows
-- alongside prior runs' data, not replace the whole table. The
-- is_incremental() guard also protects against accidental duplicate
-- inserts if this model is run more than once on the same day.
-- snapshot_date_key is always CURRENT_DATE() at run time - Spotify's
-- data has no inherent "as-of" date, so the snapshot date reflects
-- when the pipeline loaded it, not any date derived from the source
-- data itself.
-- Known limitation: this model's append-only behavior has only been
-- exercised on a single (first) run - a true second load, on a
-- different date, has not yet been tested, since this project's
-- source data is static and doesn't naturally produce a second load.
-- ================================================================

{{
    config(
        materialized='incremental',
        unique_key='streaming_snapshot_key'
    )
}}

-- Note: since Spotify's audio features are static (a one-time
-- extract, not live data), running this model on consecutive days
-- with unchanged source data will still append a full new set of
-- rows per day (one snapshot_date per run) - this is expected,
-- standard snapshot-fact behavior (recording "what we observed as
-- of this date," not "what changed"), not a bug. Deduping/handling
-- genuinely unchanged snapshots is explicitly deferred to Phase 2
-- per TDD Section 10 ("incremental/periodic reloads... to track
-- popularity drift over time").

SELECT
    {{ dbt_utils.generate_surrogate_key(['dt.track_id', 'CURRENT_DATE()']) }} AS streaming_snapshot_key,
    dt.track_key,
    d.date_key AS snapshot_date_key,
    sf.popularity AS popularity_score,
    sf.danceability,
    sf.energy,
    sf.tempo,
    sf.valence,
    sf.acousticness
FROM {{ ref('dim_track') }} dt
JOIN {{ ref('int_track_matched') }} m ON dt.track_id = m.chinook_track_id
JOIN {{ ref('int_streaming_features') }} sf ON m.spotify_track_id = sf.track_id
JOIN {{ ref('dim_date') }} d ON d.full_date = CURRENT_DATE()

{% if is_incremental() %}
WHERE d.date_key NOT IN (SELECT DISTINCT snapshot_date_key FROM {{ this }})
{% endif %}