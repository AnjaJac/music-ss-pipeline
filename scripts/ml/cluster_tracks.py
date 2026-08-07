import os
import sys
import pandas as pd

import snowflake.connector
from contextlib import closing
from snowflake.connector.pandas_tools import write_pandas

def get_connection():
    required_vars = [
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_SVC_PASSWORD",
        "SNOWFLAKE_ROLE"
    ]
    missing = [v for v in required_vars if not os.environ.get(v)]

    warehouse = os.environ.get("DBT_WAREHOUSE") or os.environ.get("SNOWFLAKE_WAREHOUSE")

    if not warehouse:
        missing.append("DBT_WAREHOUSE or SNOWFLAKE_WAREHOUSE")
        
    if missing:
        print(f"Missing required environment variables: {', '.join(missing)}")
        sys.exit(1)
    
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_SVC_PASSWORD"],
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ.get("DBT_WAREHOUSE") or os.environ.get("SNOWFLAKE_WAREHOUSE"),
        database="ANALYTICS",
        schema="MARTS",
    )

def fetch_track_data() -> pd.DataFrame:
    # Connection variable
    with get_connection() as ctx:
        with closing(ctx.cursor()) as cursor:
            query = "SELECT track_key, danceability, energy, tempo, valence, acousticness FROM ANALYTICS.MARTS.ml_track_clusters"
            cursor.execute(query)

            return cursor.fetch_pandas_all()
        

# Scaling and k-selection
from sklearn.preprocessing import StandardScaler
from sklearn.cluster import KMeans
from sklearn.metrics import silhouette_score

FEATURE_COLUMNS = ["DANCEABILITY", "ENERGY", "TEMPO", "VALENCE", "ACOUSTICNESS"]

def scale_features(df: pd.DataFrame) -> "np.ndarray":
    scaler = StandardScaler()
    return scaler.fit_transform(df[FEATURE_COLUMNS])

def select_k(X, k_range=range(2, 11)) -> dict:
    scores = {}
    for k in k_range:
        km = KMeans(n_clusters=k, random_state=42, n_init=10)
        labels = km.fit_predict(X)
        scores[k] = silhouette_score(X, labels)
    return scores

def fit_final_model(X, k=2):
    km = KMeans(n_clusters=k, random_state=42, n_init=10)
    labels = km.fit_predict(X)
    return labels

def clone_before_retrain(conn) -> str:
    """
    Creates a zero-copy clone of ml_track_clusters before any retrain
    overwrites it, per TDD Section 7.7. Uses sequential versioning
    (ml_track_clusters_v1, _v2, ...) - checks existing clone versions
    first to determine the next number.
    """
    with closing(conn.cursor()) as cursor:
        cursor.execute("SHOW TABLES LIKE 'ML_TRACK_CLUSTERS_V%' IN SCHEMA ANALYTICS.MARTS")
        existing = cursor.fetchall()
        existing_versions = []
        for row in existing:
            name = row[1]  # table name is the second column in SHOW TABLES output
            suffix = name.replace("ML_TRACK_CLUSTERS_V", "")
            if suffix.isdigit():
                existing_versions.append(int(suffix))

        next_version = max(existing_versions, default=0) + 1
        clone_name = f"ML_TRACK_CLUSTERS_V{next_version}"

        cursor.execute(f"""
            CREATE TRANSIENT TABLE ANALYTICS.MARTS.{clone_name}
            CLONE ANALYTICS.MARTS.ML_TRACK_CLUSTERS
        """)

        print(f"Cloned ml_track_clusters -> {clone_name}")
        return clone_name

def write_cluster_results(df: pd.DataFrame) -> None:
    """
    Writes cluster_id back to ml_track_clusters, matched by track_key.
    Uses write_pandas() to load results into a temporary staging table,
    then MERGE to apply cluster_id onto the existing rows (write_pandas
    alone only supports inserting new rows, not updating existing ones).
    Clones ml_track_clusters before overwriting, per Task 5.4, so the
    previous training run's exact dataset remains recoverable.
    """
    result_df = df[["TRACK_KEY", "CLUSTER_ID"]].copy()
    row_count_read = len(result_df)

    with get_connection() as conn:
        clone_before_retrain(conn)

        success, nchunks, nrows, _ = write_pandas(
            conn,
            result_df,
            table_name="ML_TRACK_CLUSTERS_STAGING",
            auto_create_table=True,
            overwrite=True,
        )
        if not success or nrows != row_count_read:
            raise RuntimeError(
                f"write_pandas failed or row count mismatch: "
                f"expected {row_count_read}, wrote {nrows}"
            )

        with closing(conn.cursor()) as cursor:
            cursor.execute("""
                MERGE INTO ANALYTICS.MARTS.ML_TRACK_CLUSTERS AS target
                USING ML_TRACK_CLUSTERS_STAGING AS source
                ON target.TRACK_KEY = source.TRACK_KEY
                WHEN MATCHED THEN
                    UPDATE SET target.CLUSTER_ID = source.CLUSTER_ID
            """)

            cursor.execute("DROP TABLE IF EXISTS ML_TRACK_CLUSTERS_STAGING")

            cursor.execute("""
                SELECT COUNT(*) AS total,
                       COUNT_IF(CLUSTER_ID IS NULL) AS null_count
                FROM ANALYTICS.MARTS.ML_TRACK_CLUSTERS
            """)
            total, null_count = cursor.fetchone()

    print(f"Rows read: {row_count_read}")
    print(f"Rows written (staging): {nrows}")
    print(f"Post-write total rows: {total}, NULL cluster_id: {null_count}")

    if null_count != 0:
        raise RuntimeError(f"Post-write validation failed: {null_count} NULL cluster_id values remain")
    if total != row_count_read:
        raise RuntimeError(f"Row count mismatch: table has {total} rows, expected {row_count_read}")

    print("Write-back verified: row counts match, zero NULLs.")



if __name__ == "__main__":
    df = fetch_track_data()
    X = scale_features(df)
    scores = select_k(X)
    for k, score in scores.items():
        print(f"k={k}: silhouette={score:.4f}")

    df["CLUSTER_ID"] = fit_final_model(X, k=2)
    print(df["CLUSTER_ID"].value_counts())
    print("Missing cluster_id:", df["CLUSTER_ID"].isnull().sum())
    write_cluster_results(df)
