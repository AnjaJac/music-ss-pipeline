-- =============================================================
-- Load Bronze Tables (Task 1.2)
-- Creates and populates the 9 Bronze/Raw tables from
-- staged files, per TDD Section 4.3 naming.
-- Run via: snowsql -c svcconn -f scripts/load_bronze_tables.sql
-- =============================================================

USE WAREHOUSE LOADING_WH;

-- ============================================================
-- raw_chinook_customers
-- ============================================================

CREATE TABLE IF NOT EXISTS RAW.CHINOOK.raw_chinook_customers (
    CustomerId VARCHAR,
    FirstName VARCHAR,
    LastName VARCHAR,
    Company VARCHAR,
    Address VARCHAR,
    City VARCHAR,
    State VARCHAR,
    Country VARCHAR,
    PostalCode VARCHAR,
    Phone VARCHAR,
    Fax VARCHAR,
    Email VARCHAR,
    SupportRepId VARCHAR
);

COPY INTO RAW.CHINOOK.raw_chinook_customers
FROM @RAW.CHINOOK.RAW_STAGE/Customer.csv.gz
FILE_FORMAT = RAW.CHINOOK.CSV_FORMAT
ON_ERROR = ABORT_STATEMENT;

-- ============================================================
-- raw_chinook_invoices
-- ============================================================

CREATE TABLE IF NOT EXISTS RAW.CHINOOK.raw_chinook_invoices (
    InvoiceId VARCHAR,
    CustomerId VARCHAR,
    InvoiceDate VARCHAR,
    BillingAddress VARCHAR,
    BillingCity VARCHAR,
    BillingState VARCHAR,
    BillingCountry VARCHAR,
    BillingPostalCode VARCHAR,
    Total VARCHAR
);

COPY INTO RAW.CHINOOK.raw_chinook_invoices
FROM @RAW.CHINOOK.RAW_STAGE/Invoice.csv.gz
FILE_FORMAT = RAW.CHINOOK.CSV_FORMAT
ON_ERROR = ABORT_STATEMENT;

-- ============================================================
-- raw_chinook_invoice_items (Source: InvoiceLine.csv)
-- ============================================================

CREATE TABLE IF NOT EXISTS RAW.CHINOOK.raw_chinook_invoice_items (
    InvoiceLineId VARCHAR,
    InvoiceId VARCHAR,
    TrackId VARCHAR,
    UnitPrice VARCHAR,
    Quantity VARCHAR
);

COPY INTO RAW.CHINOOK.raw_chinook_invoice_items
FROM @RAW.CHINOOK.RAW_STAGE/InvoiceLine.csv.gz
FILE_FORMAT = RAW.CHINOOK.CSV_FORMAT
ON_ERROR = ABORT_STATEMENT;

-- =====================================================
-- raw_chinook_tracks
-- =====================================================
CREATE TABLE IF NOT EXISTS RAW.CHINOOK.raw_chinook_tracks (
    TrackId VARCHAR,
    Name VARCHAR,
    AlbumId VARCHAR,
    MediaTypeId VARCHAR,
    GenreId VARCHAR,
    Composer VARCHAR,
    Milliseconds VARCHAR,
    Bytes VARCHAR,
    UnitPrice VARCHAR
);

COPY INTO RAW.CHINOOK.raw_chinook_tracks
FROM @RAW.CHINOOK.RAW_STAGE/Track.csv.gz
FILE_FORMAT = RAW.CHINOOK.CSV_FORMAT
ON_ERROR = ABORT_STATEMENT;

-- =====================================================
-- raw_chinook_albums
-- =====================================================
CREATE TABLE IF NOT EXISTS RAW.CHINOOK.raw_chinook_albums (
    AlbumId VARCHAR,
    Title VARCHAR,
    ArtistId VARCHAR
);

COPY INTO RAW.CHINOOK.raw_chinook_albums
FROM @RAW.CHINOOK.RAW_STAGE/Album.csv.gz
FILE_FORMAT = RAW.CHINOOK.CSV_FORMAT
ON_ERROR = ABORT_STATEMENT;

-- =====================================================
-- raw_chinook_artists
-- =====================================================
CREATE TABLE IF NOT EXISTS RAW.CHINOOK.raw_chinook_artists (
    ArtistId VARCHAR,
    Name VARCHAR
);

COPY INTO RAW.CHINOOK.raw_chinook_artists
FROM @RAW.CHINOOK.RAW_STAGE/Artist.csv.gz
FILE_FORMAT = RAW.CHINOOK.CSV_FORMAT
ON_ERROR = ABORT_STATEMENT;

-- =====================================================
-- raw_chinook_genres
-- =====================================================
CREATE TABLE IF NOT EXISTS RAW.CHINOOK.raw_chinook_genres (
    GenreId VARCHAR,
    Name VARCHAR
);

COPY INTO RAW.CHINOOK.raw_chinook_genres
FROM @RAW.CHINOOK.RAW_STAGE/Genre.csv.gz
FILE_FORMAT = RAW.CHINOOK.CSV_FORMAT
ON_ERROR = ABORT_STATEMENT;

-- =====================================================
-- raw_chinook_employees
-- =====================================================
CREATE TABLE IF NOT EXISTS RAW.CHINOOK.raw_chinook_employees (
    EmployeeId VARCHAR,
    LastName VARCHAR,
    FirstName VARCHAR,
    Title VARCHAR,
    ReportsTo VARCHAR,
    BirthDate VARCHAR,
    HireDate VARCHAR,
    Address VARCHAR,
    City VARCHAR,
    State VARCHAR,
    Country VARCHAR,
    PostalCode VARCHAR,
    Phone VARCHAR,
    Fax VARCHAR,
    Email VARCHAR
);

COPY INTO RAW.CHINOOK.raw_chinook_employees
FROM @RAW.CHINOOK.RAW_STAGE/Employee.csv.gz
FILE_FORMAT = RAW.CHINOOK.CSV_FORMAT
ON_ERROR = ABORT_STATEMENT;

-- =====================================================
-- raw_spotify_tracks
-- source_row_index captures the leading unlabeled
-- index column present in the source CSV
-- =====================================================
CREATE TABLE IF NOT EXISTS RAW.SPOTIFY.raw_spotify_tracks (
    source_row_index VARCHAR,
    track_id VARCHAR,
    artists VARCHAR,
    album_name VARCHAR,
    track_name VARCHAR,
    popularity VARCHAR,
    duration_ms VARCHAR,
    explicit VARCHAR,
    danceability VARCHAR,
    energy VARCHAR,
    key VARCHAR,
    loudness VARCHAR,
    mode VARCHAR,
    speechiness VARCHAR,
    acousticness VARCHAR,
    instrumentalness VARCHAR,
    liveness VARCHAR,
    valence VARCHAR,
    tempo VARCHAR,
    time_signature VARCHAR,
    track_genre VARCHAR
);

COPY INTO RAW.SPOTIFY.raw_spotify_tracks
FROM @RAW.SPOTIFY.RAW_STAGE/spotify_tracks.csv.gz
FILE_FORMAT = RAW.SPOTIFY.CSV_FORMAT
ON_ERROR = ABORT_STATEMENT;
