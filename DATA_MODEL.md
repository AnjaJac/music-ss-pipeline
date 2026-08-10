# Data Model — Music Sales & Streaming Analytics Pipeline

This document explains, in depth, how data flows through this project: from raw CSV files on disk, through Snowflake, dbt, and Airflow, to a Gold-layer star schema and a K-means clustering model. It covers every configuration file that shapes that flow (`dbt_project.yml`, `profiles.yml`, `packages.yml`/`dbt_packages`), every model/table/view, and the reasoning ("why") behind the major design decisions, reconstructed from the SQL comments, `schema.yml` descriptions, `docs/`, and git history.

---

## 1. The Goal

Chinook is a demo **sales** database (customers, invoices, tracks, artists — who *bought* what). The Kaggle **Spotify Tracks Dataset** is a **streaming/engagement** dataset (114k tracks with audio features like danceability, energy, valence — what is *popular* and *what it sounds like*). Individually, neither answers an interesting question. Joined together — "does a track's audio profile or streaming popularity correlate with how well it actually sold?" — they do.

The project's stated goal (`README.md`) is:

> Build a data pipeline that combines music sales data (Chinook) with streaming engagement data (Spotify) to analyze the relationship between commercial sales performance and streaming popularity, implementing a medallion (Bronze/Silver/Gold) architecture on Snowflake, orchestrated with Airflow, transformed with dbt, extended with a lightweight ML component (track clustering).

Concretely, that meant solving four hard sub-problems, in order:

1. **Ingestion** — get two structurally unrelated CSV sources into Snowflake reliably and repeatably.
2. **Entity resolution** — Chinook and Spotify have no shared key. A track has to be matched *by name*, which is messy (typos, "(feat. X)" suffixes, different scripts, remixes) and never reaches 100%.
3. **Modeling** — reshape both sources into a single, denormalized, BI-friendly Kimball star schema so sales and streaming behavior can be queried side-by-side.
4. **Analysis** — go one step further than reporting: cluster tracks by audio profile (K-means) and let the sales/region context ride along for post-hoc interpretation.

Each of these maps directly onto one architectural layer, described below.

---

## 2. Architecture at a Glance

Three technologies, three distinct jobs:

| Technology | Role | Analogy |
|---|---|---|
| **Snowflake** | Storage + compute. Every table/view in every layer (Bronze/Silver/Gold) physically lives here. | The warehouse itself — the shelves. |
| **dbt** | Transformation logic. Defines *what* every Silver/Gold table looks like, as versioned SQL, and runs it *inside* Snowflake (dbt never moves data out). | The recipe book + the person following it, working entirely at the shelves. |
| **Airflow** | Orchestration. Decides *when* and *in what order* ingestion, dbt, and the Python ML script run, and fails loudly if a step breaks. | The shift manager, running the recipes in the right sequence and checking the output. |

```mermaid
flowchart TB
    subgraph Local["Local filesystem (gitignored)"]
        CSV1["data/chinook/*.csv\n(8 files)"]
        CSV2["data/spotify/spotify_tracks.csv"]
    end

    subgraph AF["Apache Airflow (Docker Compose, orchestration only)"]
        DAG["bronze_ingestion_dag"]
    end

    subgraph SF["Snowflake (all storage + all compute)"]
        direction TB
        subgraph RAWDB["RAW database — Bronze"]
            RAWT["RAW.CHINOOK.raw_*\nRAW.SPOTIFY.raw_spotify_tracks\n(9 tables, all VARCHAR)"]
        end
        subgraph ANALYTICSDB["ANALYTICS database — Silver + Gold"]
            STG["ANALYTICS.STAGING\n(dbt views)"]
            INT["ANALYTICS.INTERMEDIATE\n(dbt views)"]
            MARTS["ANALYTICS.MARTS\n(dbt tables + snapshots)"]
        end
    end

    subgraph DBT["dbt project: dbt/music_transformations"]
        MODELS["staging/ intermediate/ marts/\nmacros/ snapshots/ tests/"]
    end

    subgraph ML["Python: scripts/ml/cluster_tracks.py"]
        KM["StandardScaler + KMeans\n(k=2, silhouette-selected)"]
    end

    CSV1 & CSV2 -->|PUT + COPY INTO| DAG
    DAG --> RAWT
    RAWT -->|dbt run --select staging| STG
    STG -->|dbt run --select intermediate| INT
    INT -->|dbt run --select marts| MARTS
    DBT -.defines SQL for.-> STG & INT & MARTS
    MARTS -->|reads ml_track_clusters| KM
    KM -->|writes cluster_id back via MERGE| MARTS
    DAG -->|triggers dbt via BashOperator| DBT
    DAG -->|triggers via BashOperator| KM
```

This is a classic **medallion architecture**:

- **Bronze** = `RAW` database — untouched, untyped (`VARCHAR` everywhere), one-to-one with the source CSVs.
- **Silver** = `ANALYTICS.STAGING` + `ANALYTICS.INTERMEDIATE` — typed, cleaned, deduplicated, joined, but not yet business-facing.
- **Gold** = `ANALYTICS.MARTS` — the final star schema (dimensions + facts) plus the ML feature table, built for BI tools and the clustering script to consume directly.

---

## 3. Snowflake — Storage & Compute Layer

All infrastructure is provisioned by one idempotent script, `scripts/snowflake_setup.sql` (run once via SnowSQL, `CREATE ... IF NOT EXISTS` throughout, safe to re-run).

### 3.1 Databases

| Database | Purpose |
|---|---|
| `RAW` | Bronze layer. Landing zone for both source systems, split by schema (see below). |
| `ANALYTICS` | Everything dbt builds: Silver (`STAGING`, `INTERMEDIATE`) and Gold (`MARTS`). |

### 3.2 Schemas

| Schema | Database | Contains |
|---|---|---|
| `CHINOOK` | `RAW` | 8 Bronze tables, one per Chinook CSV |
| `SPOTIFY` | `RAW` | 1 Bronze table, `raw_spotify_tracks` |
| `STAGING` | `ANALYTICS` | dbt staging views (typed, 1:1 with Bronze) |
| `INTERMEDIATE` | `ANALYTICS` | dbt intermediate views (deduped, joined, aggregated) |
| `MARTS` | `ANALYTICS` | dbt Gold tables: dimensions, facts, snapshots, and the ML feature table — **all in one physical schema** (see §5.2 on `generate_schema_name.sql` for why `marts.analytics` and `marts.ml` don't produce two separate schemas). |

### 3.3 Warehouses (compute)

Two `XSMALL`, auto-suspend(60s)/auto-resume warehouses, kept cheap by design:

- `LOADING_WH` — used for the `PUT`/`COPY INTO` ingestion steps (and is the service user's default warehouse).
- `DBT_WH` — used for all dbt runs (`profiles.yml` points here via the `DBT_WAREHOUSE` env var).

Both are attached to a **resource monitor** (`pipeline_budget_monitor`, 77-credit monthly quota ≈ $300 at $3.90/credit) that notifies at 90% spend and hard-suspends the warehouses at 100% — a cost guardrail, not a performance feature.

### 3.4 Security: least-privilege service account

Every automated process (Airflow tasks, dbt, the Python connector, the clustering script) authenticates as one Snowflake user: `AIRFLOW_SVC_USER`, under role `AIRFLOW_SVC_ROLE`. That role is granted, explicitly and only:

- `USAGE` on both warehouses and both databases
- `USAGE` on all 5 schemas
- `SELECT/INSERT/UPDATE/DELETE` on all *existing and future* tables in every schema (the `FUTURE TABLES` grants matter — they let dbt create new models over time without a human re-granting access each time)
- `CREATE TABLE, CREATE VIEW` on every schema (dbt needs this to materialize models)
- `READ, WRITE` on both internal stages, `USAGE` on both file formats

No `ACCOUNTADMIN`-level privilege is ever used by the automated pipeline — that role is reserved for the one-time `snowflake_setup.sql` bootstrap, run manually.

### 3.5 File formats & internal stages

One `CSV_FORMAT` file format and one `RAW_STAGE` internal stage per schema (`RAW.CHINOOK.*` and `RAW.SPOTIFY.*`), both configured identically:

```sql
TYPE = 'CSV', FIELD_DELIMITER = ',', SKIP_HEADER = 1,
FIELD_OPTIONALLY_ENCLOSED_BY = '"', NULL_IF = ('NULL','null',''), EMPTY_FIELD_AS_NULL = TRUE
```

Local CSVs are `PUT` onto these stages (auto-compressed to `.gz`), then `COPY INTO`'d into Bronze tables — Snowflake's standard bulk-load pattern.

---

## 4. dbt — Transformation Layer

The dbt project lives at `dbt/music_transformations/`. dbt's job here is narrow but central: it owns **every SQL transformation** from Bronze through Gold. Nothing in this project hand-writes `CREATE TABLE`/`INSERT` SQL for Silver or Gold objects outside of dbt.

### 4.1 `dbt_project.yml` — project-wide configuration

```yaml
name: 'music_transformations'
profile: 'music_transformations'          # must match a profile name in profiles.yml
model-paths: ["models"]
macro-paths: ["macros"]
snapshot-paths: ["snapshots"]
test-paths: ["tests"]

models:
  music_transformations:
    staging:
      +materialized: view       # Silver: cheap, always-fresh, no storage cost
      +schema: staging
    intermediate:
      +materialized: view
      +schema: intermediate
    marts:
      analytics:
        +materialized: table    # Gold: heavier queries (BI, joins) -> pay storage, save compute
        +schema: marts
      ml:
        +materialized: table
        +schema: marts
```

This is the config that decides, purely by a model's **folder location**, whether it becomes a Snowflake `VIEW` or `TABLE`, and which schema it lands in. Staging and intermediate are views (cheap to keep in sync, re-computed on every query, since they're only ever read *by other dbt models*, not BI tools). Marts are tables (materialized once per run, fast to query repeatedly from BI tools or the Python script).

Note both `marts.analytics` and `marts.ml` say `+schema: marts` — normally dbt would turn that into two physical schemas, `<target_schema>_marts` for both, which would actually collide... but this project overrides that behavior entirely — see the `generate_schema_name` macro below.

### 4.2 `profiles.yml` — how dbt connects to Snowflake and resolves schema names

This file lives **outside the dbt project**, at `docker/profiles.yml` (and is bind-mounted into the Airflow containers at `/home/airflow/.dbt/profiles.yml`; a developer's local copy lives at `~/.dbt/profiles.yml`, outside the repo, per the README).

```yaml
music_transformations:
  outputs:
    dev:
      type: snowflake
      account: "{{ env_var('SNOWFLAKE_ACCOUNT') }}"
      user: "{{ env_var('SNOWFLAKE_USER') }}"
      password: "{{ env_var('SNOWFLAKE_SVC_PASSWORD') }}"
      role: "{{ env_var('SNOWFLAKE_ROLE') }}"
      warehouse: "{{ env_var('DBT_WAREHOUSE') }}"
      database: ANALYTICS
      schema: STAGING
      threads: 4
  target: dev
```

Two things determine *where* every model actually lands:

1. **No secrets are hardcoded.** Every credential is pulled from an environment variable via dbt's `env_var()` Jinja function, sourced from the gitignored `.env` file. This is the same credential set used by `snowflake_setup.sql`, `scripts/test_connection.py`, and `scripts/ml/cluster_tracks.py` — one shared identity (`AIRFLOW_SVC_USER`) across the whole pipeline.
2. **`schema: STAGING` here is only the *default/base* schema** — it's what a model resolves to if it declares no `+schema` of its own. Every model in this project *does* declare one (via `dbt_project.yml`, per layer), so what actually determines the final schema name is the **`generate_schema_name` macro** (`macros/generate_schema_name.sql`):

```jinja
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
```

dbt's **default** behavior (if you don't override this macro) is to *concatenate* `<target_schema>_<custom_schema_name>` (e.g. `staging` + `marts` → `analytics_marts`). This project overrides that default so a model's `+schema:` config becomes the **literal, final schema name** — `+schema: marts` really means `ANALYTICS.MARTS`, not `ANALYTICS.STAGING_MARTS`. This is exactly why `marts.analytics` and `marts.ml` — two different *folders*, both configured `+schema: marts` — correctly land in the *same* physical `MARTS` schema instead of colliding or producing two schemas. It also matches the schema names actually provisioned in `snowflake_setup.sql` (`ANALYTICS.STAGING`, `ANALYTICS.INTERMEDIATE`, `ANALYTICS.MARTS` — no underscore-joined names exist).

### 4.3 `packages.yml` / `package-lock.yml` / `dbt_packages/` — dependencies

```yaml
# packages.yml
packages:
  - package: dbt-labs/dbt_utils
    version: [">=1.0.0", "<2.0.0"]
```

- **`packages.yml`** declares the project depends on `dbt_utils`, dbt's most widely-used utility package (surrogate keys, date spines, testing macros, cross-database SQL helpers).
- **`package-lock.yml`** is dbt's equivalent of a lockfile — pins the *exact* resolved version (`1.4.1`) and its checksum, so `dbt deps` is reproducible across machines/CI rather than silently picking up a new minor version.
- **`dbt_packages/`** is the actual installed package source, downloaded by `dbt deps` into this folder (git-ignored, vendored at run-time — not committed, which is why it wasn't included in the file walkthrough above). Two macros from it are used directly in this project's models:
  - `dbt_utils.generate_surrogate_key([...])` — builds every hash-based surrogate key (`track_key`, `artist_key`, `sales_key`, `track_performance_key`, `streaming_snapshot_key`) from one or more natural-key columns, so joins in the Gold layer never rely on fragile, source-system-specific IDs directly.
  - `dbt_utils.date_spine(...)` — generates `dim_date`'s one-row-per-calendar-day backbone from nothing but a start/end date expression.

### 4.4 Macros (`macros/`)

Five small, single-purpose Jinja macros, applied consistently across every staging model:

| Macro | What it does | Why |
|---|---|---|
| `safe_cast_number(column_name, scale=none)` | `CAST(col AS NUMBER)`, or `NUMBER(10, scale)` if a decimal scale is given (used for money columns like `unit_price`, `total_amount`) | Bronze tables are 100% `VARCHAR`; this is the one place raw text becomes a real numeric type. |
| `safe_cast_float(column_name)` | `CAST(col AS FLOAT)` | Same idea, for Spotify's continuous audio-feature columns. |
| `blank_to_null(column_name)` | `NULLIF(TRIM(col), '')` | Bronze's `EMPTY_FIELD_AS_NULL` only catches truly empty CSV fields; this also catches whitespace-only strings, so downstream `NULL` checks are reliable. |
| `normalize_track_name(column_name)` | Lowercases, strips accents (`TRANSLATE`), strips a large set of parenthetical suffixes (`(feat. X)`, `(remix)`, `(live)`, `(remaster(ed))`, etc.) via regex, strips remaining non-alphanumeric characters, collapses whitespace, and `NULLIF`s the result down to `''` | The single most important macro in the project — it's what makes Chinook ↔ Spotify entity resolution possible at all (see §4.6, `int_track_matched`). Applied to both track names and artist names on both sides. |
| `generate_schema_name(custom_schema_name, node)` | Overrides dbt's default schema-naming behavior | See §4.2 above — this is a dbt **hook macro** (a reserved name dbt calls automatically), not one invoked explicitly in model SQL. |

### 4.5 Staging layer (`models/staging/`) — Silver, part 1

One staging model per Bronze table (9 total: 8 Chinook + 1 Spotify), each a thin, 1:1 view over its `source()`. Responsibilities are intentionally narrow and identical across all nine: **PascalCase → snake_case renaming, type casting (via the macros above), blank-string nulling, and computing normalized name columns where relevant.** No joins happen here — that rule is stated explicitly in the SQL header comments ("per TDD 5.1's no-joins-in-staging rule").

Sources are declared in two files:
- `staging/chinook/_chinook__sources.yml` — declares the `chinook` source (`database: raw`, `schema: chinook`), listing all 8 `raw_chinook_*` tables.
- `staging/spotify/_spotify__sources.yml` — declares the `spotify` source (`database: raw`, `schema: spotify`), listing `raw_spotify_tracks`.

| Model | Source table | Grain | Key output columns |
|---|---|---|---|
| `stg_chinook_customers` | `raw_chinook_customers` | 1 row / customer | `customer_id` (PK), `support_rep_id` (→ employee FK), name/contact/address fields |
| `stg_chinook_employees` | `raw_chinook_employees` | 1 row / employee | `employee_id` (PK), `reports_to`, `title`, `birth_date`/`hire_date` (cast to `TIMESTAMP_NTZ`) |
| `stg_chinook_invoices` | `raw_chinook_invoices` | 1 row / invoice | `invoice_id` (PK), `customer_id`, `total_amount` (NUMBER(10,2)), `invoice_date` (`TIMESTAMP_NTZ`) |
| `stg_chinook_invoice_items` | `raw_chinook_invoice_items` | 1 row / line item | `invoice_line_id` (PK), `invoice_id`, `track_id`, `quantity`, `unit_price` (NUMBER(10,2)) |
| `stg_chinook_tracks` | `raw_chinook_tracks` | 1 row / track | `track_id` (PK), `album_id`, `genre_id`, `milliseconds`, `unit_price`, `track_name_normalized` |
| `stg_chinook_albums` | `raw_chinook_albums` | 1 row / album | `album_id` (PK), `artist_id`, `album_title` |
| `stg_chinook_artists` | `raw_chinook_artists` | 1 row / artist | `artist_id` (PK), `artist_name`, `artist_name_normalized` |
| `stg_chinook_genres` | `raw_chinook_genres` | 1 row / genre | `genre_id` (PK), `genre_name` |
| `stg_spotify_tracks` | `raw_spotify_tracks` | ~114k rows, **not yet deduplicated** (contains ~24,259 exact duplicate rows — see §4.6) | `track_id`, `artists`, `track_genre`, 9 audio-feature floats (`danceability` … `tempo`), `track_explicit` (BOOLEAN), `track_name_normalized`, `artist_name_normalized` (built from `SPLIT_PART(artists, ';', 1)`, i.e. the *first* listed artist only) |

`schema.yml` in each folder attaches `not_null` + `unique` tests to every primary key (`stg_spotify_tracks.track_id` intentionally gets only `not_null`, *not* `unique` — because at this layer it genuinely isn't unique yet; uniqueness is enforced one layer downstream, after dedup).

### 4.6 Intermediate layer (`models/intermediate/`) — Silver, part 2

This is where joins, deduplication, and aggregation happen — deliberately kept out of staging. Six models:

**`int_spotify_track_base`** — Deduplicates `stg_spotify_tracks` down to true one-row-per-`track_id`. Investigation (Task 2.4) confirmed ~24,259 rows are *exact* duplicates (identical across every column, differing only in the CSV's row-order artifact `source_row_index`). Tie-break: lowest `source_row_index` wins (deterministic, but arbitrary among identical rows — reproducibility, not correctness, is the goal). This model is the **single shared source of clean Spotify data** for both `int_track_matched` and `int_streaming_features`, so the dedup logic exists exactly once.

**`int_chinook_track_artist`** — Joins Chinook's `Track → Album → Artist → Genre` chain once (`stg_chinook_tracks` `JOIN` `stg_chinook_albums` `JOIN` `stg_chinook_artists` `JOIN` `stg_chinook_genres`). Chinook's schema guarantees this is a clean 1:1:1:1 relationship, so no fan-out risk. Grain stays one row per `track_id`, now carrying `artist_name`/`artist_name_normalized`, `album_title`, `genre_name` alongside it.

**`int_track_matched`** — **The entity-resolution step**, and the hinge the whole cross-source analysis depends on. `LEFT JOIN`s `int_chinook_track_artist` to `int_spotify_track_base` **on `track_name_normalized`** (the only thing the two sources share). For every candidate match it derives `match_confidence`:
- `'exact'` — both track name *and* artist name normalize to the same value
- `'track_name_only'` — track name matches, artist doesn't (or is `NULL` on either side)
- `NULL` — no Spotify candidate at all

When a Chinook track has multiple Spotify candidates, `QUALIFY ROW_NUMBER() ... PARTITION BY chinook_track_id ORDER BY (exact before track_name_only), spotify_track_id` keeps exactly one best match, deterministically. Grain: **exactly one row per Chinook `track_id`**, matched or not (`is_matched` boolean). Result (documented in `docs/task_3_1_match_rate.md`): **933 / 3,503 Chinook tracks matched (26.6%)** — 332 exact, 601 track-name-only. A [regression test](#test-int_track_matched_match_rate_floor) guards this ratio going forward.

**`int_sales_by_track`** — Aggregates `stg_chinook_invoice_items` `JOIN` `stg_chinook_invoices` to one row per `track_id`: `total_revenue`, `total_units_sold`, `num_distinct_customers`. Deliberately does **not** join to `stg_chinook_tracks` — track metadata is resolved later, in the Gold layer's `dim_track`, keeping this model a pure aggregation.

**`int_sales_by_region`** — Built on top of `int_sales_by_track`. A three-CTE pipeline: (1) revenue per `track_id` × `country` (via `stg_chinook_invoice_items → stg_chinook_invoices → stg_chinook_customers`), (2) total revenue per track across all regions, (3) the single top-revenue region per track (`QUALIFY ROW_NUMBER() ... ORDER BY region_revenue DESC = 1`). Final output: one row per track with two summary columns — `dominant_region` and `revenue_concentration_index` (dominant region's revenue ÷ total revenue — a 0–1 "how geographically concentrated is this track's revenue" score). `LEFT JOIN`ed from `int_sales_by_track`, so row counts match exactly (verified: 1,984 = 1,984).

**`int_streaming_features`** — Cleans/imputes Spotify's continuous audio-feature columns from `int_spotify_track_base`. A `genre_averages` CTE computes per-`track_genre` means; each feature column (`danceability`, `energy`, `loudness`, `speechiness`, `acousticness`, `instrumentalness`, `liveness`, `valence`, `tempo`, and `popularity`) is `COALESCE(actual_value, genre_average)`. Categorical columns (`track_key`, `track_mode`, `time_signature`) pass through unimputed — a mean isn't meaningful for a categorical value. As documented in the model, real 2026 source data has **zero** actual NULLs to impute — this logic is defensive/future-proofing, verified correct via a manually-injected-NULL test rather than by observing it fire on real data.

`intermediate/schema.yml` documents all six models in detail and attaches `not_null`/`unique`/`relationships` tests to each grain key.

### 4.7 Snapshots (`snapshots/`) — Type-2 SCD history

Two dbt **snapshots** (a distinct dbt object type from models — they append new rows on change rather than replacing data, tracking history):

- **`dim_customer`** (`snapshots/dim_customer.sql`) — snapshots `stg_chinook_customers`, `strategy='check'` on `[first_name, last_name, email, city, state, country]`. `'check'` (not `'timestamp'`) because Chinook has no reliable "last updated" column — dbt instead diffs the watched columns' values between runs.
- **`dim_employee`** (`snapshots/dim_employee.sql`) — snapshots `stg_chinook_employees`, `strategy='check'` on `[title, reports_to]`.

Both auto-generate `dbt_scd_id` (a hash unique per row-version — used downstream as the surrogate key), `dbt_valid_from`, `dbt_valid_to`. **No separate `customer_key`/`employee_key` column is created** — downstream models alias `dbt_scd_id AS customer_key` (or `employee_key`) at the point of use (see `fact_sales.sql`).

### 4.8 Marts / analytics layer (`models/marts/analytics/`) — Gold, the star schema

The final, denormalized, BI-facing layer — 3 dimensions + 3 facts, materialized as **tables**.

**Dimensions:**

- **`dim_track`** — 1 row / `track_id`. Fully denormalized: `artist_name`, `album_name`, `genre_name` are resolved text (from `int_chinook_track_artist`), not FK references — no joins needed downstream. `track_key` = `generate_surrogate_key(['track_id'])`. Also carries `explicit_flag` (from Spotify, `NULL` if unmatched) and `is_matched_to_streaming` (boolean, from `int_track_matched`). Sources: `int_chinook_track_artist`, `stg_chinook_tracks`, `int_track_matched`, `int_spotify_track_base`.
- **`dim_artist`** — 1 row / `artist_id`, from `stg_chinook_artists` alone. Deliberately thin — trusts the staging PK's existing uniqueness rather than re-deduplicating. `artist_key` = `generate_surrogate_key(['artist_id'])`.
- **`dim_date`** — A generated calendar, one row per day, built via `dbt_utils.date_spine` from `MIN(invoice_date)` (2009-01-01) through **one year past `CURRENT_DATE()`**. That forward buffer exists specifically so `fact_streaming_snapshot` (whose date is always "today," not a Chinook-derived date) never joins to a missing date row — a real staleness bug (dim_date's range fixed at build time, later falling behind `CURRENT_DATE()`) was hit and fixed here. `date_key` is a `YYYYMMDD` integer (not a hashed surrogate key — deliberately, so it stays sortable/range-filterable, standard Kimball convention). No SCD logic — a calendar doesn't change.

**Type-2 dimensions** (technically snapshots, but function as dimensions in the star schema): `dim_customer`, `dim_employee` — see §4.7.

**Facts:**

- **`fact_sales`** — Grain: **one row per invoice** (not per line item — an earlier design mistake, explicitly corrected). No `track_key` FK by design (track-level detail lives in `fact_track_performance`/`int_sales_by_track` instead — a fact-table-per-grain choice, not an oversight). `customer_key`/`employee_key` join to the Type-2 snapshots via a **date-bounded** join — `i.invoice_date < c.dbt_valid_to` (upper bound only). **Known limitation, documented in the SQL**: the lower bound (`invoice_date >= dbt_valid_from`) was deliberately dropped, because Chinook's historical invoices (2009–2013) all predate the snapshots' first-ever version (dated whenever the snapshot first ran, 2026) — a strict lower bound made every join fail (412/412 NULL) until this fix. Correct only as long as each dimension entity has exactly one version; flagged as needing revisiting once real SCD history exists. `employee_key` attribution flows indirectly: `Invoice → Customer.support_rep_id → Employee` (Chinook invoices have no direct employee FK). `sales_key` = `generate_surrogate_key(['invoice_id'])`.
- **`fact_streaming_snapshot`** — Grain: one row per matched track, per load date. Only matched tracks produce a row (`INNER JOIN` chain through `int_track_matched`). **Materialized `incremental`** (not `table`) — each run is meant to *append* a new day's snapshot of Spotify features/popularity rather than replace history, guarded by `is_incremental()` to avoid same-day duplicate inserts. `snapshot_date_key` is always `CURRENT_DATE()` — Spotify data has no inherent as-of date. Audio features are intentionally *not* folded into `dim_track` (an option explicitly considered and rejected) specifically to preserve the ability to track feature/popularity drift over multiple future loads.
- **`fact_track_performance`** — Grain: one row per **matched** track (`is_matched = TRUE`). `LEFT JOIN`s `int_sales_by_track` (not `INNER`) because a matched track may genuinely have zero sales history — verified 416/933 matched tracks have `NULL` revenue and correctly appear that way rather than being dropped. `avg_danceability`/`avg_energy` are documented as pass-through aliases, not real aggregations (there's nothing to average — `int_streaming_features` is already 1 row/track); named `avg_*` only to satisfy the task's required column spec. `track_performance_key` deliberately hashes `[track_id, 'fact_track_performance']` (a literal tag, not just `track_id`) — a real bug was caught here during verification: hashing `track_id` alone would collide byte-for-byte with `dim_track.track_key`, since `generate_surrogate_key` is a pure function of its inputs.

`marts/analytics/schema.yml` documents every model above in full, with `not_null`/`unique`/`relationships` tests wiring every fact's FK to its dimension (see §6 for the full test inventory).

### 4.9 Marts / ML layer (`models/marts/ml/`) — Gold, ML feature table

**`ml_track_clusters`** — A wide, flat feature table (deliberately *not* shaped like a star-schema fact — different consumer: a Python training script, not a BI tool). Grain: one row per track, restricted to the **intersection** of matched tracks (`is_matched = TRUE`) *and* tracks with sales history (present in `int_sales_by_region`) — every join here is a plain `JOIN`, not `LEFT JOIN`, because the failure criteria required **zero NULLs** in every feature column. Columns:
- Clustering inputs (5): `danceability`, `energy`, `tempo`, `valence`, `acousticness`
- Context-only columns (ride along, *not* clustering inputs, for post-hoc interpretation): `track_genre`, `dominant_region`, `revenue_concentration_index`
- `track_key` (join key back to `dim_track`)
- `cluster_id` — **`CAST(NULL AS INTEGER)` at dbt-build time**. This model only defines the *shape*; the Python script populates the actual values (§5). Materialized as `table`, so **re-running `dbt run` on this model wipes `cluster_id` back to `NULL`** (`CREATE OR REPLACE TABLE` semantics) — documented explicitly as a known interaction requiring the clustering script to be re-run after any dbt rebuild.

Sources: `dim_track`, `int_track_matched`, `int_streaming_features`, `int_sales_by_region`.

### 4.10 Tests

Two kinds of tests exist in this project:

1. **Schema (generic) tests** — declared in every `schema.yml` (`not_null`, `unique`, `relationships`), covering every primary key, surrogate key, and FK relationship across all layers. Per `docs/task_4_9_gold_layer_audit.md`, the full Gold-layer suite is **38/38 passing** (20 `not_null`, 12 `unique`, 6 `relationships`).
2. **Singular test** — `tests/int_track_matched_match_rate_floor.sql`: computes the live match rate from `int_track_matched` and *returns a failing row* if it drops below **20%** (current baseline: 26.6%). This isn't a run-over-run drift check (the source data is static, loaded once — there's no natural "previous run" to diff against); it's a regression guard on the *matching logic itself* (the `normalize_track_name` macro, the join condition, the confidence tiering) — verified to genuinely fail by temporarily raising the threshold above the real rate, then restoring it.

---

## 5. The Machine Learning Layer — `scripts/ml/cluster_tracks.py`

A standalone Python script (not a dbt model, since dbt doesn't run arbitrary Python against a plain SQL adapter here) that closes the loop dbt opened with `ml_track_clusters`:

1. **`fetch_track_data()`** — connects to Snowflake as `AIRFLOW_SVC_USER` (same env-var-sourced credentials as everywhere else), reads `track_key, danceability, energy, tempo, valence, acousticness` from `ANALYTICS.MARTS.ml_track_clusters` into a pandas DataFrame.
2. **`scale_features()`** — `StandardScaler` on the 5 feature columns (K-means is distance-based, so features must be on comparable scales).
3. **`select_k()`** — fits K-means for `k = 2..10`, scores each with silhouette score. Per `docs/task_5_2_cluster_selection.md`, **k=2 wins** (silhouette 0.312, clearly ahead of k=3's 0.255, with k=4–10 flat in the 0.21–0.24 range). The doc is honest that 0.312 is a modest score overall — a real, not overstated, characteristic of the data.
4. **`fit_final_model(X, k=2)`** — final K-means fit (`random_state=42, n_init=10` for reproducibility), producing `cluster_id` per row. Result: 517 tracks total, split 400/117 across the two clusters.
5. **`clone_before_retrain(conn)`** — **before every write-back**, zero-copy clones the current `ml_track_clusters` table to `ML_TRACK_CLUSTERS_V{n}` (sequential versioning, next number auto-detected via `SHOW TABLES LIKE 'ML_TRACK_CLUSTERS_V%'`). Since dbt's table materialization makes `ml_track_clusters` a `TRANSIENT` table, the clone must also be created `TRANSIENT` (Snowflake enforces matching object types for `CLONE`) — this was a real compilation error hit and fixed during development. This gives every retrain a recoverable snapshot of the exact dataset it trained on, satisfying the project's reproducibility requirement.
6. **`write_cluster_results(df)`** — writes results to a temp staging table via `write_pandas()` (which only supports inserts), then `MERGE`s `cluster_id` onto the real table matched by `track_key`, drops the staging table, and verifies post-write that row counts match and zero `cluster_id` values are `NULL` — raising `RuntimeError` otherwise, so a bad write-back fails loudly rather than silently corrupting the table.

This script is deliberately kept **outside** dbt: it needs a stateful ML library (`scikit-learn`) and a read → compute → write-back round-trip that doesn't fit dbt's declarative, SQL-only execution model.

---

## 6. Airflow — Orchestration Layer

Local Airflow (3.0.2, `CeleryExecutor`) runs via `docker/docker-compose.yaml`, built from `docker/Dockerfile` — a thin layer on the official `apache/airflow:3.0.2` image that bakes in `apache-airflow-providers-snowflake`, `dbt-snowflake`, `snowflake-connector-python[pandas]`, and `scikit-learn` (`docker/requirements-airflow.txt`), so every task (dbt, the Python connector, the clustering script) can run inside the same container without extra setup.

Key `docker-compose.yaml` wiring:
- `dags/`, `data/` (read-only), `dbt/`, `scripts/` are all bind-mounted into the containers — Airflow tasks operate on the *same* files as local development, not a copied/baked-in version.
- `docker/profiles.yml` is mounted read-only to `/home/airflow/.dbt/profiles.yml` — this is how the containerized `dbt` CLI (invoked via `BashOperator`) finds its connection config.
- Snowflake credentials (`SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_SVC_PASSWORD`, `SNOWFLAKE_ROLE`, `DBT_WAREHOUSE`) are injected as container env vars, sourced from the same `.env` used everywhere else — one credential story across Docker, dbt, and the Python scripts. A ready-made `AIRFLOW_CONN_SNOWFLAKE_CONN` Airflow Connection URI is also constructed from the same variables, for tasks that use `SnowflakeHook` directly.
- `AIRFLOW__CORE__LOAD_EXAMPLES: 'false'` — keeps the DAG list limited to this project's own two DAGs.

### 6.1 `dags/hello_world_dag.py`

A trivial one-task DAG (`say_hello` prints a string). Purpose: a Docker/Airflow environment smoke test from early setup, not part of the real pipeline.

### 6.2 `dags/bronze_ingestion_dag.py` — the real pipeline

This is the single DAG that runs the entire project end-to-end, from raw CSVs to a fully clustered Gold layer. Its structure:

```mermaid
flowchart TB
    subgraph TG1["TaskGroup: put_to_stage_taskgroup"]
        P1["put_raw_chinook_customers"]
        P2["put_raw_chinook_invoices"]
        P3["... (9 PUT tasks total,\none per Bronze table)"]
    end
    subgraph TG2["TaskGroup: copy_into_raw_taskgroup"]
        C1["copy_raw_chinook_customers\n(CREATE TABLE IF NOT EXISTS + TRUNCATE + COPY INTO)"]
        C2["copy_raw_chinook_invoices"]
        C3["... (9 COPY tasks total)"]
    end
    V["validate_bronze_row_counts\n(local CSV row/col count == Snowflake row/col count, per table)"]
    QC["final_data_quality_check\n(row-count floors + NULL cluster_id check)"]

    S1["dbt_run_staging\ndbt run --select staging"]
    SN["dbt_snapshot_scd\ndbt snapshot"]
    S2["dbt_run_intermediate\ndbt run --select intermediate"]
    T2["dbt_test_intermediate\ndbt test --select intermediate\n(includes match-rate floor test)"]
    S3["dbt_run_marts_analytics\ndbt run --select marts.analytics"]
    T3["dbt_test_marts_analytics\ndbt test --select marts.analytics"]
    S4["dbt_run_marts_ml\ndbt run --select marts.ml"]
    ML["run_clustering_task\npython3 scripts/ml/cluster_tracks.py"]

    P1 --> C1
    P2 --> C2
    P3 --> C3
    C1 & C2 & C3 --> V
    V --> S1 --> SN --> S2 --> T2 --> S3 --> T3 --> S4 --> ML --> QC
```

Design details worth calling out:

- **`CHINOOK_TABLES` + `SPOTIFY_TABLES` (9 entries total)** is a single source of truth — table name, target schema, and full column DDL for each Bronze table — used to *generate* both TaskGroups via a Python loop, rather than hand-writing 18 near-identical tasks.
- **`put_to_stage_taskgroup`** — one dynamically-generated `@task` per table, each running `PUT file://... @stage AUTO_COMPRESS=TRUE OVERWRITE=TRUE` via `SnowflakeHook`. `retries=2`.
- **`copy_into_raw_taskgroup`** — one `SQLExecuteQueryOperator` per table: `CREATE TABLE IF NOT EXISTS` (idempotent schema), `TRUNCATE` (so re-runs don't duplicate data — this DAG assumes full-refresh, not incremental, loads), then `COPY INTO ... ON_ERROR = ABORT_STATEMENT` (any malformed row aborts the whole load rather than silently skipping it).
- Each table's `put_*` task is wired `>>` to its matching `copy_*` task individually (not group-to-group), so ingestion for each source file is an independent, parallel chain.
- **`validate_bronze_row_counts`** — after *all* copy tasks finish, re-opens each local CSV, counts rows/columns, and compares against `SELECT COUNT(*)` and `INFORMATION_SCHEMA.COLUMNS` in Snowflake. Any mismatch anywhere raises `ValueError` and halts the DAG before dbt ever runs — Bronze integrity is a hard gate, not a soft warning.
- **The dbt chain runs as a strict, single-file sequence** (`>>` chained end-to-end): staging → snapshot → intermediate → *test* intermediate → marts.analytics → *test* marts.analytics → marts.ml → clustering script → final quality check. Tests are interleaved *between* layers, not deferred to the end — a broken intermediate layer halts before Gold objects are even built on top of it.
- **`final_data_quality_check`** — the last gate. Checks four Gold-layer row-count floors (`DIM_TRACK` ≥ 3503, `DIM_ARTIST` ≥ 275, `FACT_SALES` ≥ 412, `ML_TRACK_CLUSTERS` ≥ 517 — i.e., "did this run produce at least as much data as every prior verified run") and that `ml_track_clusters.cluster_id` has zero `NULL`s (i.e., the Python write-back actually completed). Failure raises `ValueError` with every specific failure listed.

The DAG itself is `schedule=None` (manually triggered, not time-based) — appropriate for a project built on two static, one-time-loaded source datasets rather than a continuously arriving feed.

---

## 7. Gold-Layer Star Schema (Entity Relationship view)

```mermaid
erDiagram
    dim_track {
        string track_key PK
        int track_id
        string track_name
        string artist_name
        string album_name
        string genre_name
        int duration_ms
        boolean explicit_flag
        number unit_price
        boolean is_matched_to_streaming
    }
    dim_artist {
        string artist_key PK
        int artist_id
        string artist_name
    }
    dim_date {
        int date_key PK
        date full_date
        int year
        int month
        string month_name
        boolean is_weekend
    }
    dim_customer {
        string dbt_scd_id PK "aliased as customer_key"
        int customer_id
        string first_name
        string last_name
        date dbt_valid_from
        date dbt_valid_to
    }
    dim_employee {
        string dbt_scd_id PK "aliased as employee_key"
        int employee_id
        string title
        int reports_to
        date dbt_valid_from
        date dbt_valid_to
    }
    fact_sales {
        string sales_key PK
        string customer_key FK
        string employee_key FK
        int date_key FK
        int invoice_id
        number total_amount
        int num_line_items
        int num_distinct_tracks
    }
    fact_streaming_snapshot {
        string streaming_snapshot_key PK
        string track_key FK
        int snapshot_date_key FK
        number popularity_score
        number danceability
        number energy
        number tempo
        number valence
        number acousticness
    }
    fact_track_performance {
        string track_performance_key PK
        string track_key FK
        number total_revenue
        int total_units_sold
        int num_distinct_customers
        number streaming_popularity
        number avg_danceability
        number avg_energy
    }
    ml_track_clusters {
        string track_key FK
        number danceability
        number energy
        number tempo
        number valence
        number acousticness
        string track_genre
        string dominant_region
        number revenue_concentration_index
        int cluster_id
    }

    dim_customer ||--o{ fact_sales : "1 customer version : many sales"
    dim_employee ||--o{ fact_sales : "1 employee version : many sales"
    dim_date ||--o{ fact_sales : "1 day : many sales"
    dim_track ||--o| fact_streaming_snapshot : "1 track : 0-1 snapshot/day"
    dim_date ||--o{ fact_streaming_snapshot : "1 day : many snapshots"
    dim_track ||--o| fact_track_performance : "1 track : 0-1 (matched only)"
    dim_track ||--o| ml_track_clusters : "1 track : 0-1 (matched + sold)"
```

Notice `fact_sales` has **no** `track_key` — that's deliberate (§4.8): invoice-grain facts don't carry track-level detail; that lives in `fact_track_performance`. `dim_artist` isn't directly wired to a fact table either — artist attribution is denormalized straight into `dim_track.artist_name`, per the "fully denormalized, no downstream joins needed" design.

---

## 8. Tracing One Record Through Every Layer

To make the abstraction concrete — following a single Chinook track end-to-end:

1. **Bronze**: A row in `data/chinook/Track.csv` (e.g. `TrackId=1978, Name="Voodoo"`) is `PUT` + `COPY INTO`'d, untouched and untyped, into `RAW.CHINOOK.raw_chinook_tracks`.
2. **Staging**: `stg_chinook_tracks` casts `TrackId` to `NUMBER`, trims/nulls `Name`, and computes `track_name_normalized = 'voodoo'` via `normalize_track_name()`.
3. **Intermediate**: `int_chinook_track_artist` joins it through Album → Artist → Genre, attaching `artist_name_normalized`. `int_track_matched` then tries to join `'voodoo'` against every Spotify `track_name_normalized`, computes a `match_confidence`, and keeps the single best candidate (or none).
4. **Gold**: `dim_track` denormalizes the whole chain into one row, hashing `track_id` into a stable `track_key`. If matched, that same track_key later appears in `fact_streaming_snapshot` (its audio features, dated `CURRENT_DATE()`), `fact_track_performance` (its combined sales + streaming performance), and — if it *also* has sales history — `ml_track_clusters` (its 5 clustering features).
5. **Sales side**: Every `InvoiceLine.csv` row referencing `TrackId=1978` flows through `stg_chinook_invoice_items` → `int_sales_by_track` (aggregated revenue/units) → `int_sales_by_region` (dominant country) → both `fact_track_performance` and `ml_track_clusters`.
6. **ML**: If the track lands in `ml_track_clusters`, `cluster_tracks.py` reads its 5 scaled audio features, K-means assigns it `cluster_id ∈ {0, 1}`, and the script `MERGE`s that value back onto the exact same row in Snowflake — closing the loop from raw CSV to a machine-learned label, orchestrated end-to-end by one Airflow DAG.

---

## 9. How the Project Got Here (Epic-by-Epic, from git history)

The commit history shows a deliberately incremental build, one small task per branch/PR (`feature/task-X.X-...`), each merged independently — visible directly in `git log`:

- **Epic 0–1 (setup & Bronze)** — Snowflake environment setup, service role, `snowsql`/Python connector verification, then the 9 Bronze tables and their load scripts (Tasks 0.x–1.x).
- **Epic 2 (staging)** — one PR per staging model, plus the `normalize_track_name` macro (with a follow-up fix for empty-string matching) and staging-layer tests (Task 2.3–2.4).
- **Epic 3 (intermediate / entity resolution)** — Spotify dedup (`int_spotify_track_base`, Task 3.0), the Chinook track/artist join (Task 3.0 follow-up), the core matching model (`int_track_matched`, Task 3.1) with its match-rate analysis written up in `docs/task_3_1_match_rate.md`, sales aggregation (Tasks 3.2–3.3), streaming feature imputation (Task 3.4), and the intermediate-layer test suite including the match-rate regression floor (Task 3.5).
- **Epic 4 (Gold / star schema)** — dimensions and facts built one at a time (Tasks 4.1–4.8: `dim_track`, `dim_artist`, `dim_date`, `dim_customer`, `dim_employee`, `fact_sales`, `fact_streaming_snapshot`, `fact_track_performance`), interspersed with real bugs found and fixed along the way (`dim_date` staleness, a missing `popularity` column), culminating in the full-layer audit (Task 4.9, `docs/task_4_9_gold_layer_audit.md` — 38/38 tests passing).
- **Epic 5 (ML)** — the `ml_track_clusters` feature table (Task 5.1), the clustering script with silhouette-based `k` selection (Task 5.2, `docs/task_5_2_cluster_selection.md`), write-back via `write_pandas` + `MERGE` (Task 5.3), and the clone-before-retrain persistence mechanism (Task 5.4).
- **Epic 6 (orchestration)** — assembling everything above into the single `bronze_ingestion_dag`, wiring ingestion → validation → the full dbt chain → clustering → final quality gate into one DAG.

Each task consistently followed the same discipline: build the model, write its `schema.yml` tests and description *at the same time* (not deferred), and — for the trickier/ambiguous steps — write up the reasoning and results in `docs/`. That's why this document has been able to cite specific verified numbers (26.6% match rate, 38/38 tests, k=2/0.312 silhouette) rather than approximate them.

---

## 10. Known Limitations & Explicitly Deferred Work

Documented directly in model comments and `docs/`, not hidden:

- **Entity resolution is exact-normalized-string-match only** — no fuzzy/edit-distance matching. Deferred to "Phase 2."
- **Non-Latin-script track titles are structurally unmatchable** — `normalize_track_name` intentionally nulls them out to avoid false collisions, at the cost of losing any real matches among them.
- **`fact_sales`'s Type-2 SCD join only checks the upper bound** (`dbt_valid_to`), not the lower bound — correct today only because `dim_customer`/`dim_employee` each have exactly one version per entity so far; will need revisiting once real historical versions accumulate.
- **`fact_streaming_snapshot`'s incremental append-only behavior has only been exercised on a single load** — a genuine second day's run (which would append a second `snapshot_date`) hasn't been tested yet, since the source data is a static, one-time extract.
- **`ml_track_clusters.cluster_id` is reset to `NULL` by any `dbt run` on that model** — the Python clustering script must always be re-run afterward; this is a manual sequencing dependency the DAG encodes correctly, but is easy to break if the model is ever run ad hoc, outside the DAG.
- **Deduping repeated, unchanged streaming snapshots** across multiple loads is explicitly deferred to Phase 2.
