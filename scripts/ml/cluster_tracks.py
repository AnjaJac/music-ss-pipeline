import os
import sys
import pandas as pd

import snowflake.connector
from contextlib import closing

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

if __name__ == "__main__":
    df = fetch_track_data()
    X = scale_features(df)
    scores = select_k(X)
    for k, score in scores.items():
        print(f"k={k}: silhouette={score:.4f}")

    df["CLUSTER_ID"] = fit_final_model(X, k=2)
    print(df["CLUSTER_ID"].value_counts())
    print("Missing cluster_id:", df["CLUSTER_ID"].isnull().sum())
