# Industrial Predictive Maintenance on Google Cloud

[![Tests](https://github.com/pramod05edu-afk/predictive-maintenance-gcp/actions/workflows/tests.yml/badge.svg)](https://github.com/pramod05edu-afk/predictive-maintenance-gcp/actions/workflows/tests.yml)

A serverless data platform that turns machine sensor data into maintenance insights. It combines a PySpark batch pipeline, an event-driven streaming pipeline, a BigQuery star schema and an interactive dashboard.

**Stack:** BigQuery · Dataproc Serverless (PySpark) · Pub/Sub · Cloud Run · Cloud Scheduler · Cloud Storage · Python · SQL · Streamlit

**[Open the live dashboard](https://group9-ai4i-dashboard-980273275651.europe-west3.run.app)** (the first load can take a few seconds).

> **Note:** The event simulator ran from 6 to 16 December 2026, and again on 20–21 December to record the [demo video](#demo-video). It is now paused to avoid ongoing cloud costs, so the **Live** page and short time ranges (24 h, 7 days) show little or no data. Use **All** or **Sep–Nov** to explore the dashboard. The demo video and the [screenshot below](#dashboard) show the live feed while it was running.

![Dashboard overview](docs/images/dashboard_overview.png)

## Demo video

A two-minute tour with voice-over and subtitles: the plant overview, a self-service analysis of tool wear, the drill-down from plant to machine, and the live streaming feed.

https://github.com/user-attachments/assets/65684762-ace6-4634-9a6f-50e6498db10d

## The problem

A manufacturer has machine data in CSV files. Nobody can see which machines run under abnormal conditions, why machines fail, or when a tool should be replaced. This project makes those questions answerable from one dashboard.

## Architecture

![Architecture](docs/images/architecture.png)

- **Batch:** CSV → Cloud Storage → PySpark on Dataproc Serverless (clean, derive risk indicators, enrich) → Parquet → staging table → `MERGE` into BigQuery.
- **Streaming:** Cloud Scheduler triggers a simulator every 10 minutes → Pub/Sub → Cloud Run validates each event → BigQuery. Failed events go to a dead-letter topic after 5 attempts.
- **Automation:** a daily job writes one KPI row per day.
- **Serving:** a Streamlit dashboard on Cloud Run with a read-only identity.

## Results

| Finding | Detail |
|---|---|
| **Tool wear drives failures** | The failure rate is about 2–3% for tools under 200 minutes of use and about 15% between 200 and 249 minutes |
| **Inconsistent labels fixed** | 27 contradictory rows were resolved, so recorded failures went from 339 to 357. The original values are kept for audit |
| **93% less data scanned** | A 7-day query reads 19 KB instead of 283 KB after daily partitioning and clustering |
| **Original data unchanged** | All 130,000 source values are identical in the CSV and in BigQuery, confirmed by matching fingerprints |
| **Low cost** | The whole project cost less than USD 5 |

## Design decisions

| Decision | Why |
|---|---|
| Star schema with one fact table and five dimensions | Simple joins and business-friendly attributes to filter by |
| `MERGE` from a staging table instead of overwriting | Batch reruns are idempotent and never touch streamed rows |
| Same business rules for batch and streaming | [`ai4i_rules.py`](streaming/ai4i_rules.py) mirrors the Spark rules, so streamed and batch rows are comparable |
| `event_id` as insert ID | BigQuery drops most duplicates when Pub/Sub delivers an event twice (best effort) |
| Parameterised SQL with a 2 GB cap per query | Protects against SQL injection and accidental cost |

## Dashboard

| Drill-down: plant → line → machine → cycle | Live feed of streamed events |
|---|---|
| ![Drill-down](docs/images/dashboard_drilldown.png) | ![Live feed](docs/images/dashboard_live.png) |

| Explore: choose metric, dimension and chart | Compare machines, lines or periods |
|---|---|
| ![Explore](docs/images/dashboard_explore.png) | ![Compare](docs/images/dashboard_compare.png) |

## Run it locally

You need Python 3.13 and Docker. No Google Cloud account is needed. Run the commands from the repository root, in PowerShell or Bash.

1. Build the tables with Spark:

   ```bash
   docker run --rm -v "${PWD}:/work" -w /work spark:3.5.3-python3 /opt/spark/bin/spark-submit src/transform.py data/ai4i2020.csv output/warehouse
   docker run --rm -v "${PWD}:/work" -w /work spark:3.5.3-python3 /opt/spark/bin/spark-submit src/enrich.py output/warehouse output/curated
   ```

2. Install the packages, then run the tests and the integrity test:

   ```bash
   pip install -r requirements-dev.txt
   pytest
   python src/validate_synthetic.py
   ```

3. Start the dashboard on the local files.

   PowerShell:

   ```powershell
   $env:DASHBOARD_BACKEND="duckdb"; $env:DATA_DIR="../output/curated"; cd dashboard; python -m streamlit run app.py
   ```

   Bash:

   ```bash
   cd dashboard && DASHBOARD_BACKEND=duckdb DATA_DIR=../output/curated python -m streamlit run app.py
   ```

## Tests

GitHub Actions runs these on every push and pull request:

- **Business rules:** every risk limit, the failure labels, and shifts in Berlin time.
- **Batch and streaming match:** all 10,000 rows go through the Spark job and the streaming rules, and every column must be identical.
- **Event consumer:** invalid events are rejected, and failed inserts are retried. BigQuery is replaced by a fake, so no cloud account is needed.
- **Data integrity:** the synthetic columns changed none of the original values.

## Deploy

To deploy it to Google Cloud, follow [docs/setup.md](docs/setup.md).

## Repository structure

```
src/         PySpark jobs (explore, transform, enrich) and the data integrity test
streaming/   Event publisher, shared business rules, Cloud Run consumer
sql/         Table setup, MERGE, views, business queries and checks
dashboard/   Streamlit application
tests/       Automated tests, run by GitHub Actions
docs/        Setup guide, data exploration, transformations, synthetic data
data/        Source dataset and its licence
```

## Limitations

- **Simulated context:** the dataset has no timestamps or machine IDs. Both were added synthetically, and the live events are simulated from historical cycles. Differences between machines, lines, shifts and months are therefore not real findings. See [docs/synthetic_data.md](docs/synthetic_data.md).
- **Rules, not machine learning:** risk levels come from fixed thresholds. The dataset defines its heat, power and overstrain failures with the same thresholds, so the flags describe abnormal conditions. They do not prove that failures can be predicted in advance.
- **Small data:** the fact table has about 11,000 rows. The saving from partitioning shows in bytes scanned and matters for cost only at larger volumes.

## Team

University project for the course *Cloud Computing and Data Architectures* at SRH Heidelberg, 2026, by a team of four:

| Team member | Main responsibility |
|---|---|
| **Pramodkumar Shivanna** (repository owner) | Cloud platform, data processing and streaming |
| Anuj Milind Kamble | Business analysis, automation and architecture |
| Gourav Sathegala Somanna | Data warehouse, security and data quality |
| Akash Mamilla | Dashboard, cost monitoring and documentation |

This is a cleaned-up public version of our private course repository, so the commit history does not show who did what.

## Licence

- **Code and documentation:** [MIT](LICENSE)
- **Dataset** (`data/ai4i2020.csv`): [AI4I 2020 Predictive Maintenance Dataset](https://doi.org/10.24432/C5HS5C), UCI Machine Learning Repository, licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
