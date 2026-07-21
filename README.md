## Music Sales & Streaming Analytics Pipeline

### 1.1 Project Description
This project builds a data pipeline that combines music sales data (Chinook) with streaming engagement data (Spotify tracks dataset) to analyze the relationship between commercial sales performance and streaming popularity. The pipeline demonstrates a medallion (Bronze/Silver/Gold) architecture on Snowflake, orchestrated with Airflow, transformed with dbt, and extended with a lightweight machine learning component (track clustering).
 
### 1.2 Repository Structure
- dags/ → Airflow DAGs
- dbt/ → dbt project (staging/intermediate/marts/snapshots/macros)
- docker/ → local Airflow via Docker Compose
- scripts/ → one-time setup scripts (SnowSQL) and connection tests
- data/ → local source datasets (gitignored, not tracked)
- docs/ → TDD, epics, other design docs
### 1.3 Branching Convention
- main → stable, no direct commits
- feature/task-x.x-task-name
- PRs are required for merge
 
## SnowSQL Setup

Installed via Homebrew:
```bash
brew install --cask snowflake-snowsql
```

**Note:** the installer doesn't add the binary to `PATH` automatically on macOS. If `snowsql -v` returns "command not found" after install, add this to `~/.zshrc`:
```bash
export PATH="/Applications/SnowSQL.app/Contents/MacOS:$PATH"
```
then `source ~/.zshrc`.

Connection config lives at `~/.snowsql/config` (outside the repo, not committed — contains account/username). Connect with:
```bash
snowsql -c myconn
```