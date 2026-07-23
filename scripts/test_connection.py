"""
Test script for the Snowflake Python connector.
Connects using the AIRFLOW_SVC_USER service account and confirms
connectivity by running SELECT CURRENT_VERSION();

Credentials are sourced from environment variables — never hardcoded.
Per TDD Section 8.2: connection management via env vars / Airflow
Connections, matching the pattern used elsewhere in this project.

Usage:
    source .env
    python scripts/test_connection.py
"""

import os
import sys

import snowflake.connector

def get_connection():
    required_vars = [
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_SVC_PASSWORD",
        "SNOWFLAKE_ROLE",
        "SNOWFLAKE_WAREHOUSE"
    ]
    missing = [v for v in required_vars if not os.environ.get(v)]
    if missing:
        print(f"Missing required environment variables: {', '.join(missing)}")
        sys.exit(1)
    
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_SVC_PASSWORD"],
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"]
    )

def main():
    conn = get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT CURRENT_VERSION();")
        result = cursor.fetchone()
        print(f"Snowflake connection successful. Current version: {result[0]}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()

    
