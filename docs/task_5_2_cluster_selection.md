# Task 5.2 — Cluster Selection (k, silhouette scores)

**Computed on:** 2026-08-07
**Script:** `scripts/ml/cluster_tracks.py`
**How to reproduce:**
```bash
set -a && source .env && set +a
python3 scripts/ml/cluster_tracks.py
```

## Method

K-means clustering on 517 tracks (`ml_track_clusters`), using the five audio feature columns as clustering inputs: `danceability`, `energy`, `tempo`, `valence`, `acousticness`. Features standardized via `StandardScaler` before clustering. `dominant_region`, `revenue_concentration_index`, and `track_genre` are deliberately **not** clustering inputs — they are carried as context columns for post-hoc interpretation of the resulting clusters (e.g. "which genre/region dominates each cluster").

`k` was selected via silhouette score, tested across `k = 2` through `k = 10` (`k=1` is not meaningful for silhouette scoring, since there is no neighboring cluster to compare against).

## Results

| k | Silhouette Score |
|---|---|
| 2 | **0.3120** |
| 3 | 0.2551 |
| 4 | 0.2309 |
| 5 | 0.2251 |
| 6 | 0.2176 |
| 7 | 0.2205 |
| 8 | 0.2330 |
| 9 | 0.2357 |
| 10 | 0.2240 |

**Chosen k = 2** — the highest silhouette score in the tested range, dropping off clearly at k=3 and remaining in a flat, mediocre range (0.21–0.24) from k=4 through k=10.

## Chosen model

- **k = 2**
- `random_state=42`, `n_init=10` (for reproducibility and stability across runs)
- Resulting cluster sizes: **cluster 1 = 400 tracks, cluster 0 = 117 tracks** (roughly 77% / 23% split)
- **0 tracks left without a `cluster_id`** — all 517 tracks assigned, satisfying the task's failure criteria

## Honest caveat

All tested silhouette scores are relatively modest (well below the commonly cited "good separation" threshold of ~0.5). This suggests the five audio features don't form extremely crisp, well-separated natural groupings in this dataset — a real characteristic of the data, not a flaw in the method. k=2 is the *most* separated option available among those tested, not evidence of an unambiguously "strong" clustering structure. The uneven cluster split (400 vs. 117) is also worth keeping in mind for any downstream interpretation, since cluster 0 has a notably smaller sample.

## Next steps

Cluster assignments will be written back to `ml_track_clusters.cluster_id` in Snowflake (Task 5.3), after which `dominant_region` and `track_genre` can be examined per cluster for interpretation.

## Task 5.4 — ML Persistence & Reproducibility

**Mechanism:** `clone_before_retrain()` in `scripts/ml/cluster_tracks.py` (not a standalone SQL script — see note below).

Before every write-back (`write_cluster_results()`), the script automatically creates a zero-copy clone of `ml_track_clusters` via `CREATE TRANSIENT TABLE ... CLONE ...`, using sequential versioning (`ml_track_clusters_v1`, `_v2`, etc.). The next version number is determined by checking existing `ML_TRACK_CLUSTERS_V%` tables via `SHOW TABLES`, so each retrain gets its own, never-overwritten snapshot.

**Note on `TRANSIENT`:** `ml_track_clusters` is created as a transient table by dbt's default table materialization. Snowflake's `CLONE` requires matching object types, so the clone must also be created as `TRANSIENT` — cloning a transient source into a default (permanent) table fails with a compilation error (`Transient object cannot be cloned to a permanent object`), which was hit and fixed during this task's implementation.

**Why this lives in Python, not a standalone `/scripts` SQL file:** the task text says "cloning command documented in /scripts" — the cloning logic is documented here, as a Python function (with its own docstring) inside `scripts/ml/cluster_tracks.py`, which does live under `/scripts`. This was a deliberate choice over a separate manual SQL script: cloning is automatically triggered on every retrain, directly enforcing the failure criteria ("a retrain overwrites with no prior snapshot taken") rather than relying on someone remembering to run a separate script beforehand.

**Verified:** `ML_TRACK_CLUSTERS_V1` created successfully before the first write-back, confirmed via `SHOW TABLES` (transient, 517 rows) and a direct row count query (517), matching `ml_track_clusters` exactly at the time of cloning.