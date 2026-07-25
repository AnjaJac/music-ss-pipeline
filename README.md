# Music Sales & Streaming Analytics Pipeline

This project builds a data pipeline that combines music sales data (Chinook) with streaming engagement data (Spotify tracks dataset) to analyze the relationship between commercial sales performance and streaming popularity. The pipeline implements a medallion (Bronze/Silver/Gold) architecture on Snowflake, orchestrated with Airflow, transformed with dbt, and extended with a lightweight machine learning component (track clustering).

See `docs/` for the full Technical Design Document and epic/task breakdown.

## Repository Structure

```
.
├── dags/                    # Airflow DAGs
├── dbt/
│   └── music_transformations/   # dbt project (staging/intermediate/marts/snapshots/macros)
├── docker/                  # Local Airflow via Docker Compose
├── scripts/                 # One-time setup scripts (SnowSQL) and connection tests
├── data/                    # Local source datasets (gitignored, not tracked)
├── docs/                    # TDD, epics, other design docs
├── .github/                 # PR template
├── requirements.txt         # Pinned Python dependencies for local dev
└── dbt_env/                 # Local Python virtual environment (gitignored)
```
## Branching Convention

- `main` → stable, no direct commits
- `feature/task-x.x-task-name` → one branch per task
- PRs required to merge into `main`

## Environment Setup

### 1. Python environment

Requires **Python 3.12+** (developed/tested on 3.12.4).

```bash
python3 -m venv dbt_env
source dbt_env/bin/activate
pip install -r requirements.txt
```

This installs `dbt-snowflake`, `snowflake-connector-python`, `pandas`, and `scikit-learn` — pinned to versions verified to install cleanly together (see `requirements.txt`).

### 2. SnowSQL (CLI, one-time admin/setup tool)

Installed via Homebrew:
```bash
brew install --cask snowflake-snowsql
```

**Note:** the installer doesn't add the binary to `PATH` automatically on macOS. If `snowsql -v` returns "command not found," add this to `~/.zshrc`:
```bash
export PATH="/Applications/SnowSQL.app/Contents/MacOS:$PATH"
```
then `source ~/.zshrc`.

Connection config lives at `~/.snowsql/config` (outside the repo, not committed — contains account/username). Connect with:
```bash
snowsql -c myconn
```

### 3. Snowflake infrastructure

All databases, schemas, warehouses, the internal stage/file format, the least-privilege service role/user (`AIRFLOW_SVC_ROLE` / `AIRFLOW_SVC_USER`), and the resource monitor are provisioned via a single versioned script:

```bash
snowsql -c myconn -f scripts/snowflake_setup.sql -D SNOWFLAKE_SVC_PASSWORD="$SNOWFLAKE_SVC_PASSWORD"
```

The service user's password is never hardcoded — it's passed in via SnowSQL variable substitution, sourced from a local, gitignored `.env` file (see `.env.example` for the required variables).

### 4. dbt

The dbt project lives in `dbt/music_transformations/`. Connection config (`~/.dbt/profiles.yml`) lives outside the repo and pulls the service user's password from the `SNOWFLAKE_SVC_PASSWORD` environment variable via dbt's `env_var()` function — never hardcoded.

```bash
source .env
cd dbt/music_transformations
dbt debug
```

### 5. Docker & Airflow

Local Airflow (3.0.2) runs via Docker Compose, built from a custom `Dockerfile` (`docker/`) that extends the official Airflow image with the Snowflake provider baked in.

```bash
cd docker
docker compose build
docker compose up airflow-init
docker compose up -d
```

Airflow UI: [http://localhost:8080](http://localhost:8080) (default login `airflow` / `airflow`). Example DAGs are disabled (`AIRFLOW__CORE__LOAD_EXAMPLES=false`).

### 6. Snowflake Python connector

```bash
source .env
python3 scripts/test_connection.py
```

Confirms the Python connector can authenticate as `AIRFLOW_SVC_USER` and run a query — this is the same connection pattern Airflow tasks will use for loading data and running the ML clustering step.

## Environment Variables

Copy `.env.example` to `.env` and fill in real values locally. `.env` is gitignored and must never be committed. Required variables:

- `SNOWFLAKE_ACCOUNT`
- `SNOWFLAKE_USER`
- `SNOWFLAKE_SVC_PASSWORD`
- `SNOWFLAKE_ROLE`
- `SNOWFLAKE_WAREHOUSE`

## Data Acquisition

Source datasets are not committed to this repo (`/data` is gitignored) — download them manually before running any loading/staging tasks.

**Chinook** (sales data — customers, invoices, tracks, artists, etc.), CSV export, one file per table:
[https://www.kaggle.com/datasets/anurag629/chinook-csv-dataset](https://www.kaggle.com/datasets/anurag629/chinook-csv-dataset)

Download and extract into `data/chinook/`.

**Spotify Tracks Dataset** (~114k real tracks with audio features — danceability, energy, valence, etc.):
[https://www.kaggle.com/datasets/maharshipandya/-spotify-tracks-dataset](https://www.kaggle.com/datasets/maharshipandya/-spotify-tracks-dataset)

Download and save as `data/spotify/spotify_tracks.csv`.

**Note:** several similarly-named Spotify datasets exist on Kaggle, including at least one explicitly synthetic variant — use the link above specifically, and spot-check a few rows for real, recognizable artist names before proceeding.