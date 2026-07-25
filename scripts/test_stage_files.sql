-- ===================================================
-- Stage Local Files (Task 1.1)
-- Uploads local Chinook and Spotify CSVs to their
-- respective Snowflake internal stages via PUT
-- Per TDD Section 4.3 / Epic 1 Task 1.1
-- Run via: snowsql -c svcconn -f scripts/test_stage_files.sql
-- ===================================================

USE WAREHOUSE LOADING_WH;

-- ===================================================
-- Chinook files -> RAW.CHINOOK.RAW_STAGE
-- ===================================================

PUT file:///Users/anjajacimovic/Desktop/music-ss-pipeline/data/chinook/*.csv @RAW.CHINOOK.RAW_STAGE AUTO_COMPRESS=TRUE;

-- ===================================================
-- Spotify file -> RAW.SPOTIFY.RAW_STAGE
-- ===================================================

PUT file:///Users/anjajacimovic/Desktop/music-ss-pipeline/data/spotify/spotify_tracks.csv @RAW.SPOTIFY.RAW_STAGE AUTO_COMPRESS=TRUE;

-- ===================================================
-- Verification
-- ===================================================

LIST @RAW.CHINOOK.RAW_STAGE;
LIST @RAW.SPOTIFY.RAW_STAGE;