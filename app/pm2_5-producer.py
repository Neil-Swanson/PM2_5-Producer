# app/pm2_5-producer.py

import os
import json
import time
import logging
from datetime import datetime

from dotenv import load_dotenv
import pyarrow.dataset as ds
from adlfs import AzureBlobFileSystem
from confluent_kafka import Producer


# ------------------------------------------------------------
# Config & logging
# ------------------------------------------------------------

BASE_DIR = os.path.dirname(os.path.dirname(__file__))
ENV_PATH = os.path.join(BASE_DIR, "config", "settings.env")
if os.path.exists(ENV_PATH):
    load_dotenv(ENV_PATH)

# ADLS Gen2 config
STORAGE_ACCOUNT_NAME = os.getenv("STORAGE_ACCOUNT_NAME")
STORAGE_ACCOUNT_KEY = os.getenv("STORAGE_ACCOUNT_KEY")
CONTAINER_NAME = os.getenv("CONTAINER_NAME")
PARQUET_PATH = os.getenv("PARQUET_PATH")

TEST_ADLS_ONLY = os.getenv("TEST_ADLS_ONLY", "false").lower() == "true"

# Event Hubs config
EH_NAMESPACE = os.getenv("EH_NAMESPACE")
EH_CONNECTION_STRING = os.getenv("EH_CONNECTION_STRING")
EH_NAME = os.getenv("EH_NAME")

# Replay tuning
SPEED_FACTOR = float(os.getenv("SPEED_FACTOR", "3600"))  # 1 hour per second by default

EVENT_TIME_COL = os.getenv("EVENT_TIME_COL", "datetime_gmt")
MONITOR_ID_COL = os.getenv("MONITOR_ID_COL", "monitor_id")
PM25_PARAM = os.getenv("PM25_PARAM", "parameter_name")
PM25_COL = os.getenv("PM25_COL", "sample_measurement")
PM25_UNITS = os.getenv("PM25_UNITS", "pm25_units")
PM25_QUAL = os.getenv("PM25_QUAL", "pm25_qualifier")
PM25_MDL = os.getenv("PM25_MDL", "pm25_mdl")

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
MAX_MESSAGES = int(os.getenv("MAX_MESSAGES", "0"))  # 0 = no limit
START_DATE = os.getenv("START_DATE", "")
END_DATE = os.getenv("END_DATE", "")
MONITOR_ID_FILTER = os.getenv("MONITOR_ID_FILTER", "")

logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
logger = logging.getLogger("pm_25-producer")

# ------------------------------------------------------------
# Helpers: filters
# ------------------------------------------------------------

def parse_monitor_filter():
    """
    Returns a set of monitor_ids to keep, or None if no filter.
    """
    if not MONITOR_ID_FILTER:
        return None
    ids = [m.strip() for m in MONITOR_ID_FILTER.split(",") if m.strip()]
    return set(ids) if ids else None


def parse_date_safe(s: str):
    if not s:
        return None
    return datetime.strptime(s, "%Y-%m-%d").date()


# ------------------------------------------------------------
# Producer & data access
# ------------------------------------------------------------

def create_producer() -> Producer:
    if not EH_NAMESPACE or not EH_CONNECTION_STRING or not EH_NAME:
        raise ValueError("Event Hubs configuration missing. Check EH_NAMESPACE, EH_CONNECTION_STRING, EH_NAME.")

    conf = {
        "bootstrap.servers": f"{EH_NAMESPACE}.servicebus.windows.net:9093",
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "$ConnectionString",
        "sasl.password": EH_CONNECTION_STRING,
        "client.id": "pm_25-producer-simulator",
    }
    return Producer(conf)


def delivery_report(err, msg):
    if err is not None:
        logger.error("Delivery failed for key=%s: %s", msg.key(), err)


def load_dataset() -> ds.Dataset:
    """
    Build a pyarrow Dataset pointing at parquet in ADLS Gen2
    using account name + account key.
    """
    if not (STORAGE_ACCOUNT_NAME and STORAGE_ACCOUNT_KEY and CONTAINER_NAME and PARQUET_PATH):
        raise ValueError(
            "ADLS config missing. Ensure STORAGE_ACCOUNT_NAME, STORAGE_ACCOUNT_KEY, "
            "CONTAINER_NAME, PARQUET_PATH are set."
        )

    logger.info(
        "Loading parquet from ADLS Gen2: account=%s, container=%s, path=%s",
        STORAGE_ACCOUNT_NAME, CONTAINER_NAME, PARQUET_PATH,
    )

    fs = AzureBlobFileSystem(
        account_name=STORAGE_ACCOUNT_NAME,
        account_key=STORAGE_ACCOUNT_KEY,
    )

    # PARQUET_PATH is the path *inside* the container
    dataset = ds.dataset(PARQUET_PATH, format="parquet", filesystem=fs)
    return dataset


def iterate_rows_sorted(dataset: ds.Dataset):
    """
    Stream rows ordered by datetime_gmt, with optional
    date range and monitor_id filters.
    """
    start_date = parse_date_safe(START_DATE)
    end_date = parse_date_safe(END_DATE)
    monitor_filter = parse_monitor_filter()

    logger.info(
        "Row filters -> START_DATE=%s, END_DATE=%s, MONITOR_ID_FILTER=%s",
        start_date, end_date, monitor_filter,
    )

    scanner = dataset.scanner()
    for batch in scanner.to_batches():
        pdf = batch.to_pandas()

        # Ensure datetime type
        pdf[EVENT_TIME_COL] = pdf[EVENT_TIME_COL].astype("datetime64[ns]")

        # Apply date filters
        if start_date or end_date:
            event_dates = pdf[EVENT_TIME_COL].dt.date
            if start_date:
                pdf = pdf[event_dates >= start_date]
            if end_date:
                pdf = pdf[event_dates <= end_date]

        # Apply monitor filter
        if monitor_filter:
            pdf = pdf[pdf[MONITOR_ID_COL].astype(str).isin(monitor_filter)]

        if pdf.empty:
            continue

        pdf = pdf.sort_values(EVENT_TIME_COL)

        for _, row in pdf.iterrows():
            yield row


# ------------------------------------------------------------
# Main replay logic
# ------------------------------------------------------------

def test_adls_only(dataset: ds.Dataset, limit: int = 5):
    """
    Simple connectivity test: prints a few rows and exits.
    """
    logger.info("TEST_ADLS_ONLY=true -> listing first %d rows and exiting", limit)
    scanner = dataset.scanner()
    shown = 0
    for batch in scanner.to_batches():
        pdf = batch.to_pandas()
        for _, row in pdf.head(limit - shown).iterrows():
            logger.info("Sample row: %s", row.to_dict())
            shown += 1
            if shown >= limit:
                logger.info("ADLS test complete.")
                return
        if shown >= limit:
            break

def main():
    logger.info("Starting PM2.5 replay simulator")
    logger.info(
        "ADLS source -> account=%s, container=%s, path=%s",
        STORAGE_ACCOUNT_NAME, CONTAINER_NAME, PARQUET_PATH,
    )
    logger.info("Event Hubs namespace: %s, hub: %s", EH_NAMESPACE, EH_NAME)
    logger.info("Speed factor: %s", SPEED_FACTOR)
    logger.info(
        "MAX_MESSAGES=%s, START_DATE=%s, END_DATE=%s, MONITOR_ID_FILTER=%s",
        MAX_MESSAGES, START_DATE, END_DATE, MONITOR_ID_FILTER,
    )

    dataset = load_dataset()

    # ADLS connectivity test mode
    if TEST_ADLS_ONLY:
        test_adls_only(dataset, limit=5)
        return
    
    producer = create_producer()

    prev_event_time = None
    count = 0

    try:
        for row in iterate_rows_sorted(dataset):
            event_time = row[EVENT_TIME_COL]

            # Pace according to event-time gaps
            if prev_event_time is not None:
                delta_seconds = (event_time - prev_event_time).total_seconds()
                sleep_seconds = max(delta_seconds / SPEED_FACTOR, 0.0)
                if sleep_seconds > 0:
                    time.sleep(sleep_seconds)

            payload = {
                "monitor_id": str(row[MONITOR_ID_COL]),
                "event_time_gmt": event_time.isoformat(),
                "parameter": str(row[PM25_PARAM]),
                "concentration": (
                    float(row[PM25_COL]) if row[PM25_COL] is not None else None
                ),
                "unit": str(row[PM25_UNITS]),
                "qualifier": str(row[PM25_QUAL]),
                "mdl": str(row[PM25_MDL]),
                "source_system": "AQS_CSV_REPLAY",
                "ingest_time": datetime.utcnow().isoformat(),
            }

            key_bytes = payload["monitor_id"].encode("utf-8")
            value_bytes = json.dumps(payload).encode("utf-8")

            producer.produce(
                topic=EH_NAME,
                key=key_bytes,
                value=value_bytes,
                callback=delivery_report,
            )
            producer.poll(0)

            prev_event_time = event_time
            count += 1

            if count % 10000 == 0:
                logger.info(
                    "Produced %d messages so far; last event_time_utc=%s",
                    count,
                    event_time,
                )
            
            if MAX_MESSAGES > 0 and count >= MAX_MESSAGES:
                logger.info("MAX_MESSAGES=%d reached, stopping replay", MAX_MESSAGES)
                break


    except KeyboardInterrupt:
        logger.warning("Replay interrupted by user")
    finally:
        logger.info("Flushing producer...")
        producer.flush()
        logger.info("Replay completed. Total messages produced: %d", count)


if __name__ == "__main__":
    main()