# PM2.5 Real-Time Replay Simulator

This project replays historical hourly PM2.5 (particulate matter <2.5um) monitoring data from Azure Data Lake Storage Gen2 into Azure Event Hubs (Kafka protocol) to mimic a real-time stream. It is designed to drive a downstream Spark Structured Streaming + Delta Lake pipeline on Azure Databricks (not part of this repo).

The purpose of this application is to simulate a PM2.5 sensor collecting hourly measurements and sending kafka-esque messages to Azure Event Hubs for downstream applications to consume. This application can be used as a tool for learning how to process streaming data in a configurable manner. This can also be used as a psuedo-shim with your application to communicate with Azure Event Hubs.

The dataset used to develop this application was derived from the [U.S. EPA Air Quality System pre-generated hourly datasets for PM2.5 FRM/FEM Mass (88101)](https://aqs.epa.gov/aqsweb/airdata/download_files.html#Raw). Yearly files were unzipped, compiled and lightly processed using Spark Scala on Azure Databricks and saved as a parquet file on ADLS Gen2. This application can be cloned and easily adapted to fit your data schema.


---

## Architecture Overview

```
ADLS Gen2 (Parquet)  -->  Replay Producer (this app)  -->  Azure Event Hubs  -->  Databricks Streaming
```

1. **ADLS Gen2** - Stores a Parquet file with historical hourly PM2.5 data.
2. **Replay Producer (this app)** - Python process running on an Azure VM:
   - Reads the Parquet file from ADLS Gen2.
   - Replays rows in event-time order at a configurable speed.
   - Publishes JSON events to Azure Event Hubs (Kafka protocol).
3. **Downstream (not in this repo)** - Databricks Structured Streaming job:
   - Consumes from Event Hubs.
   - Writes to Delta tables (facts, alerts, aggregates).
   - Powers dashboards/analytics.

Each event carries:
- `event_time_gmt` - original measurement timestamp (event time).
- `ingest_time` - when the Replay Producer sent the event (processing time).

---

## Project Structure

```text
pm2_5-producer/
  app/
    __init__.py
    pm2_5-producer.py       # main replay simulator
  config/
    settings.example.env    # template — copy to settings.env and fill in values
    settings.env            # your real config (never commit this)
  scripts/
    run_producer.sh         # convenience launcher (activates venv, runs app)
  requirements.txt
  README.md
  .gitignore
```

---

## Prerequisites

- Python 3.10+
- An **Azure Storage Account** with ADLS Gen2 enabled, containing a Parquet file of PM2.5 data
- An **Azure Event Hubs** namespace (Standard or Premium tier) with a hub/topic created
- Network access from the machine running this producer to both Azure services

---

## Setup

1. **Clone the repo and enter the project directory:**

   ```bash
   cd pm2_5-producer
   ```

2. **Create and activate a virtual environment:**

   ```bash
   python3 -m venv venv
   source venv/bin/activate        # macOS/Linux
   # venv\Scripts\activate         # Windows
   ```

3. **Install dependencies:**

   ```bash
   pip install -r requirements.txt
   ```

4. **Configure the application:**

   ```bash
   cp config/settings.example.env config/settings.env
   ```

   Open `config/settings.env` and fill in all required values. See the [Configuration Reference](#configuration-reference) below.

> **Important:** `config/settings.env` contains secrets. Ensure it is listed in `.gitignore` and never committed to version control.

---

## Running the Producer

**Option A — convenience script (recommended):**

```bash
bash scripts/run_producer.sh
```

The script checks that the `venv` directory exists, activates it, and launches the app.

**Option B — run directly:**

```bash
source venv/bin/activate
python app/pm2_5-producer.py
```

**Test ADLS connectivity only (no events sent to Event Hubs):**

Set `TEST_ADLS_ONLY=true` in `settings.env`, then run the producer. It will read and log the first 5 rows of the Parquet file and exit.

---

## Configuration Reference

Copy `config/settings.example.env` to `config/settings.env` and set each variable.

### ADLS Gen2 (required)

| Variable | Description |
|---|---|
| `STORAGE_ACCOUNT_NAME` | Azure Storage account name |
| `STORAGE_ACCOUNT_KEY` | Account key (primary or secondary) |
| `CONTAINER_NAME` | Blob container name |
| `PARQUET_PATH` | Path to the Parquet file inside the container (e.g., `data/pm25.parquet`) |

### Event Hubs (required unless `TEST_ADLS_ONLY=true`)

| Variable | Description |
|---|---|
| `EH_NAMESPACE` | Event Hubs namespace name (without `.servicebus.windows.net`) |
| `EH_CONNECTION_STRING` | Full connection string, e.g. `Endpoint=sb://...` |
| `EH_NAME` | Event Hub (topic) name, e.g. `pm25-stream` |

### Replay Tuning (optional)

| Variable | Default | Description |
|---|---|---|
| `SPEED_FACTOR` | `3600` | Replay speed multiplier. `3600` means 1 hour of data per real second. Higher = faster. |
| `MAX_MESSAGES` | `0` | Stop after this many messages. `0` = no limit. |
| `START_DATE` | _(none)_ | Only replay data on or after this date (`YYYY-MM-DD`). |
| `END_DATE` | _(none)_ | Only replay data on or before this date (`YYYY-MM-DD`). |
| `MONITOR_ID_FILTER` | _(none)_ | Comma-separated list of `monitor_id` values to include. Empty = all monitors. |
| `LOG_LEVEL` | `INFO` | Python log level (`DEBUG`, `INFO`, `WARNING`, `ERROR`). |
| `TEST_ADLS_ONLY` | `false` | Set to `true` to test ADLS connectivity without connecting to Event Hubs. |

### Column Mapping (optional — match to your Parquet schema)

These default values match a common AQS dataset schema. Override them if your Parquet file uses different column names.

| Variable | Default | Column in Parquet |
|---|---|---|
| `EVENT_TIME_COL` | `event_time_utc` | Timestamp of the measurement |
| `MONITOR_ID_COL` | `monitor_id` | Monitor station identifier |
| `PM25_PARAM` | `parameter_name` | Parameter/pollutant name field |
| `PM25_COL` | `concentration` | PM2.5 concentration value |
| `PM25_UNITS` | `pm25_units` | Unit of measure |
| `PM25_QUAL` | `pm25_qualifier` | Data qualifier flag |
| `PM25_MDL` | `pm25_mdl` | Method detection limit |


---

## Event Payload Schema

Each message published to Event Hubs is a JSON object keyed by `monitor_id`:

```json
{
  "monitor_id":       "string  — station identifier",
  "event_time_gmt":   "string  — ISO 8601 timestamp of measurement (event time)",
  "parameter":        "string  — pollutant/parameter name",
  "concentration":    "float   — PM2.5 concentration (null if missing)",
  "unit":             "string  — unit of measure",
  "qualifier":        "string  — data qualifier flag",
  "mdl":              "string  — method detection limit",
  "source_system":    "string  — always 'AQS_CSV_REPLAY'",
  "ingest_time":      "string  — ISO 8601 UTC timestamp when this event was produced"
}
```

---

## Replay Behavior

- Rows are replayed in ascending `event_time` order.
- The producer sleeps between events proportional to the event-time gap divided by `SPEED_FACTOR`. At `SPEED_FACTOR=3600`, one hour of historical data plays back in approximately one real second.
- Progress is logged every 10,000 messages.
- Graceful shutdown on `Ctrl+C`: the producer flushes in-flight messages before exiting.

---

## Dependencies

| Package | Version | Purpose |
|---|---|---|
| `confluent-kafka` | 2.3.0 | Kafka/Event Hubs producer |
| `pyarrow` | 16.0.0 | Parquet reading |
| `adlfs` | 2024.4.0 | ADLS Gen2 filesystem access |
| `pandas` | 2.2.0 | Row-level data manipulation |
| `fsspec` | 2024.3.1 | Filesystem abstraction layer |
| `python-dotenv` | 1.0.1 | `.env` file loading |
