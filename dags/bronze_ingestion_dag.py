from airflow.sdk import dag, task
from airflow.utils.task_group import TaskGroup
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime

CONN_ID = "snowflake_conn"

# Single source of truth for both TaskGroups: one entry per
# source file / Bronze table. Column definitions match what
# was verified in Task 0.8 / Task 1.2.
CHINOOK_TABLES = [
    {
        "file": "Customer.csv",
        "table": "raw_chinook_customers",
        "schema": "CHINOOK",
        "columns": "CustomerId VARCHAR, FirstName VARCHAR, LastName VARCHAR, Company VARCHAR, "
                   "Address VARCHAR, City VARCHAR, State VARCHAR, Country VARCHAR, PostalCode VARCHAR, "
                   "Phone VARCHAR, Fax VARCHAR, Email VARCHAR, SupportRepId VARCHAR",
    },
    {
        "file": "Invoice.csv",
        "table": "raw_chinook_invoices",
        "schema": "CHINOOK",
        "columns": "InvoiceId VARCHAR, CustomerId VARCHAR, InvoiceDate VARCHAR, BillingAddress VARCHAR, "
                   "BillingCity VARCHAR, BillingState VARCHAR, BillingCountry VARCHAR, "
                   "BillingPostalCode VARCHAR, Total VARCHAR",
    },
    {
        "file": "InvoiceLine.csv",
        "table": "raw_chinook_invoice_items",
        "schema": "CHINOOK",
        "columns": "InvoiceLineId VARCHAR, InvoiceId VARCHAR, TrackId VARCHAR, UnitPrice VARCHAR, Quantity VARCHAR",
    },
    {
        "file": "Track.csv",
        "table": "raw_chinook_tracks",
        "schema": "CHINOOK",
        "columns": "TrackId VARCHAR, Name VARCHAR, AlbumId VARCHAR, MediaTypeId VARCHAR, GenreId VARCHAR, "
                   "Composer VARCHAR, Milliseconds VARCHAR, Bytes VARCHAR, UnitPrice VARCHAR",
    },
    {
        "file": "Album.csv",
        "table": "raw_chinook_albums",
        "schema": "CHINOOK",
        "columns": "AlbumId VARCHAR, Title VARCHAR, ArtistId VARCHAR",
    },
    {
        "file": "Artist.csv",
        "table": "raw_chinook_artists",
        "schema": "CHINOOK",
        "columns": "ArtistId VARCHAR, Name VARCHAR",
    },
    {
        "file": "Genre.csv",
        "table": "raw_chinook_genres",
        "schema": "CHINOOK",
        "columns": "GenreId VARCHAR, Name VARCHAR",
    },
    {
        "file": "Employee.csv",
        "table": "raw_chinook_employees",
        "schema": "CHINOOK",
        "columns": "EmployeeId VARCHAR, LastName VARCHAR, FirstName VARCHAR, Title VARCHAR, ReportsTo VARCHAR, "
                   "BirthDate VARCHAR, HireDate VARCHAR, Address VARCHAR, City VARCHAR, State VARCHAR, "
                   "Country VARCHAR, PostalCode VARCHAR, Phone VARCHAR, Fax VARCHAR, Email VARCHAR",
    },
]

SPOTIFY_TABLES = [
    {
        "file": "spotify_tracks.csv",
        "table": "raw_spotify_tracks",
        "schema": "SPOTIFY",
        "columns": "source_row_index VARCHAR, track_id VARCHAR, artists VARCHAR, album_name VARCHAR, "
                   "track_name VARCHAR, popularity VARCHAR, duration_ms VARCHAR, explicit VARCHAR, "
                   "danceability VARCHAR, energy VARCHAR, key VARCHAR, loudness VARCHAR, mode VARCHAR, "
                   "speechiness VARCHAR, acousticness VARCHAR, instrumentalness VARCHAR, liveness VARCHAR, "
                   "valence VARCHAR, tempo VARCHAR, time_signature VARCHAR, track_genre VARCHAR",
    },
]

ALL_TABLES = CHINOOK_TABLES + SPOTIFY_TABLES

@dag(
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bronze", "ingestion"],
)
def bronze_ingestion_dag():

    with TaskGroup("put_to_stage_taskgroup") as put_group:
        put_tasks = {}
        for entry in ALL_TABLES:
            @task(task_id=f"put_{entry['table']}", retries=2)
            def put_file(entry=entry):
                hook=SnowflakeHook(snowflake_conn_id=CONN_ID)
                stage=f"RAW.{entry['schema']}.RAW_STAGE"
                local_path=f"/opt/airflow/data/{entry['schema'].lower()}/{entry['file']}"
                hook.run(f"PUT file://{local_path} @{stage} AUTO_COMPRESS=TRUE OVERWRITE=TRUE")
            
            put_tasks[entry["table"]] = put_file()
    
    with TaskGroup("copy_into_raw_taskgroup") as copy_group:
        copy_tasks = {}
        for entry in ALL_TABLES:
            stage_file = f"RAW.{entry['schema']}.RAW_STAGE/{entry['file']}.gz"
            create_and_load_sql = f"""
                CREATE TABLE IF NOT EXISTS RAW.{entry['schema']}.{entry['table']} (
                    {entry['columns']}
                );

                TRUNCATE TABLE RAW.{entry['schema']}.{entry['table']};

                COPY INTO RAW.{entry['schema']}.{entry['table']}
                FROM @{stage_file}
                FILE_FORMAT = RAW.{entry['schema']}.CSV_FORMAT
                ON_ERROR = ABORT_STATEMENT;
            """

            copy_tasks[entry["table"]] = SQLExecuteQueryOperator(
                task_id=f"copy_{entry['table']}",
                conn_id=CONN_ID,
                sql=create_and_load_sql,
                retries=2,
            )

    @task(task_id="validate_bronze_row_counts")
    def validate_bronze_row_counts():
        import csv

        hook = SnowflakeHook(snowflake_conn_id=CONN_ID)
        mismatches = []

        for entry in ALL_TABLES:
            local_path = f"/opt/airflow/data/{entry['schema'].lower()}/{entry['file']}"

            with open(local_path, newline="", encoding="utf-8") as f:
                reader = csv.reader(f)
                header = next(reader)
                local_column_count = len(header)
                local_row_count = sum(1 for _ in reader)
            
            snowflake_row_count = hook.get_first(
                f"SELECT COUNT(*) FROM RAW.{entry['schema']}.{entry['table']};"
            )[0]
            snowflake_columns = hook.get_records(
                f"""
                SELECT COLUMN_NAME
                FROM RAW.INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_NAME = '{entry['table'].upper()}';
                """
            )
            snowflake_column_count = len(snowflake_columns)

            if local_row_count != snowflake_row_count:
                mismatches.append(
                    f"{entry['table']}: row count mismatch "
                    f"(local={local_row_count}, snowflake={snowflake_row_count})"
                )

            if local_column_count != snowflake_column_count:
                mismatches.append(
                    f"{entry['table']}: column count mismatch "
                    f"(local={local_column_count}, snowflake={snowflake_column_count})"
                )

        if mismatches:
            raise ValueError("Bronze validation failed:\n" + "\n".join(mismatches))
        print(f"All {len(ALL_TABLES)} Bronze tables validated successfully.")


    for entry in ALL_TABLES:
        put_tasks[entry["table"]] >> copy_tasks[entry["table"]]
    
    validation = validate_bronze_row_counts()
    list(copy_tasks.values()) >> validation


bronze_ingestion_dag()