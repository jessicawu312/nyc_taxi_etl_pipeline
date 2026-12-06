# NYC Taxi Data Pipeline

An end-to-end, repeatable data engineering pipeline built on the public NYC Yellow Taxi dataset. **Airflow** extracts data from Postgres on a daily schedule and loads it into **Snowflake**, **dbt** transforms it in layers with data quality tests, and a z-score anomaly detector combined with the **Claude API** generates a short natural-language summary for each anomaly.

## Architecture

```
Postgres (simulated on-prem source)
      │  Airflow: daily schedule, extracts one day slice by pickup_datetime
      ▼
Snowflake RAW layer (raw data)
      │  dbt: staging → intermediate → marts
      ▼
Snowflake DBT_DEV layer (transformed, analytics-ready data)
      │  Airflow: z-score anomaly detection → Claude generates summaries
      ▼
Snowflake ANOMALY_SUMMARY (anomalies + AI summaries)
```

## Demo

Screenshots from the Airflow UI of a previous run on a Snowflake trial account.

**Daily extract & load, backfilled for Jan–Mar 2024** (`nyc_taxi_extract_load_snowflake`)

![Airflow grid view of the extract and load DAG](docs/images/airflow_extract_load_grid.png)

**Anomaly detection with Claude-generated summaries** (task log of `generate_summaries_and_write`)

![Airflow task log showing anomaly summaries written to Snowflake](docs/images/airflow_anomaly_summary_log.png)

## Results

- Loaded Jan–Mar 2024 NYC Yellow Taxi data into the Snowflake RAW layer with a daily backfilled DAG
- dbt: 14 data tests passed (0 warnings, 0 errors)
- Anomaly detection: scanned 2,183 hourly records and flagged 49 anomalies (|z-score| > 2.5), each with a Claude-generated summary written to `ANOMALY_SUMMARY`

## Airflow DAGs

| DAG                                      | Description                                                                                                                                                           |
| ---------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `nyc_taxi_daily_count`                   | Counts the trips for a single day in Postgres, used to validate the "slice one day by logical_date" query logic                                                       |
| `nyc_taxi_extract_load_snowflake`        | Extracts one full day of data and loads it into the Snowflake RAW layer; backfilled to simulate about 90 days of history (Jan–Mar 2024)                               |
| `nyc_taxi_anomaly_detection_llm_summary` | Triggered manually once; runs z-score anomaly detection over the whole mart table and asks Claude for a one-sentence summary (in Traditional Chinese) of each anomaly |

All DAGs send a Slack notification through a webhook when a task fails.

## Tech Stack

- **Airflow 2.9**: scheduling and orchestration of extraction, anomaly detection and LLM calls, plus Slack failure alerts
- **dbt (dbt-snowflake)**: staging / intermediate / marts transformations with built-in and custom data quality tests
- **Snowflake**: cloud data warehouse for the raw and analytics layers
- **PostgreSQL**: simulated on-prem source database
- **Docker / Docker Compose**: containerized Postgres, Airflow and dbt for a consistent, one-command environment
- **Anthropic Claude API**: generates a one-sentence summary for each detected anomaly
- **Python**: pandas, SQLAlchemy, snowflake-connector-python

## Design Highlights

- **Incremental slice extraction**: each run processes the day given by Airflow's `logical_date`, so backfilling past dates requires no code changes.
- **No large payloads in XCom**: extraction and loading run in a single task instead of passing a full DataFrame through XCom. Only the anomaly results (a small number of rows) are passed through XCom.
- **Layered modeling**: staging standardizes columns and filters out known bad records; intermediate computes hourly aggregates; marts add analysis columns such as day of week and weekend flag.
- **Data quality tests**: `not_null`, `unique`, `accepted_values`, a custom generic test `non_negative`, and a singular test that checks staging contains no records outside the expected date range.
- **Grouped z-score**: baselines are computed per `(is_weekend, hour_of_day)`. Weekdays show a commuter double peak while weekends peak late at night, so without grouping the normal weekend late-night peak would be flagged as an anomaly.
- **Alerting never breaks the main flow**: if the Slack notification itself fails, it only logs the error and does not fail the original task.

## Project Structure

```
NYC_Taxi/
├── docker-compose.yaml       # Postgres, Airflow, dbt and script containers
├── .env.example              # Environment variable template (copy to .env)
├── docs/images/              # Screenshots used in this README
├── scripts/                  # One-off data download / import scripts
│   ├── download_taxi_data.py
│   └── load_to_postgres.py
├── dags/                     # Airflow DAGs
│   ├── common_alerts.py      # Shared Slack failure notification
│   ├── nyc_taxi_daily_count.py
│   ├── nyc_taxi_extract_load_snowflake.py
│   └── nyc_taxi_anomaly_detection_llm_summary.py
└── dbt_project/              # dbt project
    ├── models/               # staging → intermediate → marts
    └── tests/                # singular / generic tests
```

## Getting Started

> You need your own Snowflake account, an Anthropic API key, and a Slack webhook URL (Slack is optional; notifications are skipped if it is not set).

1. Clone this repository.
2. Copy `.env.example` to `.env` and fill in your Snowflake connection details, Anthropic API key and Slack webhook URL.
3. In Snowflake, create the database and the `RAW` schema (the default database name is `NYC_TAXI_ANALYTICS`).
4. Start all services:
   ```bash
   docker compose up -d --build
   ```
5. Download the NYC Taxi data and import it into Postgres:
   ```bash
   docker compose exec python-scripts python download_taxi_data.py
   docker compose exec python-scripts python load_to_postgres.py
   ```
6. Open `http://localhost:8080` (username and password are both `airflow`), enable and backfill `nyc_taxi_extract_load_snowflake` to load the data into the Snowflake RAW layer.
7. Run the dbt transformations and tests:
   ```bash
   docker compose exec dbt dbt run
   docker compose exec dbt dbt test
   ```
8. Trigger `nyc_taxi_anomaly_detection_llm_summary` manually. The results are written to the `ANOMALY_SUMMARY` table in Snowflake.

> **Note:** the Postgres and Airflow credentials in `docker-compose.yaml` are demo values **for local testing only**. Do not use them in any exposed environment.

## Known Limitations and Roadmap

- [ ] Add GitHub Actions CI (Python lint and syntax checks)
- [ ] Loading is append-only, so re-running the same day creates duplicate rows; add deduplication or idempotent loading
- [ ] Convert the dbt intermediate / marts models to incremental models to reduce recomputation as data grows
- [ ] Read the Postgres credentials from environment variables as well

## Data Source

[NYC Taxi & Limousine Commission (TLC) Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). This project uses the Yellow Taxi data for January–March 2024.