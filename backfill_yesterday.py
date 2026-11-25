from botocore.config import Config
import pandas as pd
import duckdb as db
import psycopg2
import requests
import logging
import json
import time
import boto3
import os
import sys
from dotenv import load_dotenv
from datetime import datetime, timezone, date, timedelta
from pathlib import Path

PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(PROJECT_ROOT, "crypto_warehouse.duckdb")

# Load Cloudflare R2 credentials from local .env file
# In Fly.io these values are provided through secrets instead
load_dotenv()
R2_ACCOUNT_ID = os.getenv("R2_ACCOUNT_ID")
R2_ACCESS_KEY = os.getenv("R2_ACCESS_KEY")
R2_SECRET_KEY = os.getenv("R2_SECRET_KEY")
R2_ENDPOINT = os.getenv("R2_ENDPOINT")
R2_BUCKET = os.getenv("R2_BUCKET")
NEON_DATABASE_URL = os.getenv("NEON_DATABASE_URL")

# ---------------------------
# Logging Configuration
# ---------------------------


def configure_logger():
    logger = logging.getLogger("crypto_pipeline")
    logger.setLevel(logging.INFO)
    logger.propagate = True

    log_path = os.getenv("CRYPTO_LOG_PATH")
    if not log_path:
        log_path = (
            "/data/crypto_logging.log"
            if os.path.isdir("/data")
            else os.path.join(PROJECT_ROOT, "crypto_logging.log")
        )
    log_path = os.path.abspath(log_path)
    os.makedirs(os.path.dirname(log_path), exist_ok=True)

    if not any(
        isinstance(handler, logging.FileHandler)
        and os.path.abspath(handler.baseFilename) == log_path
        for handler in logger.handlers
    ):
        file_handler = logging.FileHandler(
            log_path, mode="a", encoding="utf-8")
        file_handler.setFormatter(logging.Formatter(
            "%(asctime)s %(levelname)s %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        ))
        logger.addHandler(file_handler)

    if not logging.getLogger().handlers and not any(
        isinstance(handler, logging.StreamHandler)
        and not isinstance(handler, logging.FileHandler)
        for handler in logger.handlers
    ):
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(logging.Formatter(
            "%(asctime)s %(levelname)s %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        ))
        logger.addHandler(stream_handler)

    return logger


logger = configure_logger()

# ---------------------------
# Parameters
# ---------------------------
coins = [
    "bitcoin",
    "ethereum",
    "tether",
    "binancecoin",
    "ripple"
]

# ---------------------------
# Dates to backfill
# Usage:
#   python backfill_yesterday.py                  -> backfills yesterday
#   python backfill_yesterday.py 2026-11-19      -> backfills only 2026-11-19 (1 day)
#   python backfill_yesterday.py 2026-11-19 2026-11-24 -> backfills 19th to 24th
#   python backfill_yesterday.py 2026-11-19 2026-11-21 2026-11-24 -> backfills those 3 days
# ---------------------------


def parse_date(s):
    y, m, d = map(int, s.split("-"))
    return date(y, m, d)


if len(sys.argv) == 1:
    # No date typed -> yesterday only
    DATES_TO_BACKFILL = [date.today() - timedelta(days=1)]

elif len(sys.argv) == 2:
    # 1 date typed -> that 1 day only
    DATES_TO_BACKFILL = [parse_date(sys.argv[1])]

elif len(sys.argv) == 3:
    # 2 dates typed -> loop from start to end inclusive
    start = parse_date(sys.argv[1])
    end = parse_date(sys.argv[2])
    # If typed backwards, fix it
    if start > end:
        start, end = end, start
    DATES_TO_BACKFILL = []
    d = start
    while d <= end:
        DATES_TO_BACKFILL.append(d)
        d += timedelta(days=1)
    # If start == end, this runs once, so you get 1 day

else:
    # 3+ dates typed -> use exactly those dates
    DATES_TO_BACKFILL = [parse_date(arg) for arg in sys.argv[1:]]

# Remove duplicates and sort
DATES_TO_BACKFILL = sorted(set(DATES_TO_BACKFILL))

print(f"Backfilling: {DATES_TO_BACKFILL}")

# ---------------------------
# Extract
# ---------------------------


def extract_coin_data(
    coin,
    snapshot_date,
    session
):

    url = (
        f"https://api.coingecko.com/api/v3/coins/{coin}/history?date={snapshot_date}")

    # Retry up to 3 times to handle temporary API failures
    # such as timeouts and rate limits
    for attempt in range(3):

        logger.info(f"{coin} - Attempt {attempt + 1}")
        # error handling..
        try:

            logger.info(f"Fetching {coin} data")

            response = session.get(
                url,
                timeout=10
            )

            response.raise_for_status()

            data = response.json()
            logger.info(f"{coin} data pull completed")

            return data

        except requests.exceptions.Timeout:
            # Exponential backoff:
            # 5s → 10s → 20s
            wait_time = 5 * (2 ** attempt)

            logger.warning(
                f"{coin} timed out. Waiting {wait_time} seconds before retry...")
            time.sleep(wait_time)
            continue

        except requests.exceptions.HTTPError as e:

            wait_time = 5 * (2 ** attempt)

            if response.status_code == 429:

                logger.warning(
                    f"{coin} rate limited. Waiting {wait_time} seconds before retry...")
                time.sleep(wait_time)
                continue

            logger.error(f"{coin} HTTP Error: {e}")
            return None

        except requests.exceptions.ConnectionError as e:
            if attempt < 2:
                wait_time = 5 * (2 ** attempt)
                logger.warning(
                    f"{coin} connection failed: {e}. Retrying in {wait_time} seconds..."
                )
                time.sleep(wait_time)
                continue

            logger.error(f"{coin} Connection Error: {e}")
            return None

        except json.JSONDecodeError as e:
            logger.error(f"{coin} returned bad JSON: {e}")
            return None

        except requests.exceptions.RequestException as e:
            logger.error(f"{coin} Request Error: {e}")
            return None

        finally:
            logger.info(f"{coin} attempt {attempt + 1} completed")

    return None

# ---------------------------
# Transform
# ---------------------------


def transform_data(
    data,
    snapshot_date
):

    record = {
        "coin_id": data["id"],
        "symbol": data["symbol"],
        "snapshot_date": snapshot_date,
        "price_usd": data["market_data"]["current_price"]["usd"],
        "market_cap_usd": data["market_data"]["market_cap"]["usd"],
        "total_volume_usd": data["market_data"]["total_volume"]["usd"],
        "ingestion_time": datetime.now()
    }
    return record

# ---------------------------
# Validate
# ---------------------------


def validate_data(df):

    # Ensure all requested coins were successfully extracted
    expected_rows = len(coins)
    if df.empty:
        logger.error("DataFrame is empty")
        return False

    # Detect duplicate business keys before loading
    # (coin_id + snapshot_date)
    duplicate_count = df.duplicated(
        subset=[
            "coin_id",
            "snapshot_date"]).sum()

    if len(df) != expected_rows:
        logger.error(f"Expected {expected_rows} rows but got {len(df)}")
        return False

    if duplicate_count > 0:
        logger.error(f"Found {duplicate_count} duplicates")
        return False

    logger.info(f"Rows extracted: {len(df)}")
    return True

# ---------------------------
# Load
# ---------------------------

# ---------------------------
# DuckDB Load
# ---------------------------


def load_to_duckdb(df):

    logger.info("Loading data into DuckDB")

    conn = db.connect(DB_PATH)

    conn.register("crypto_df", df)

    # Historical warehouse table storing daily crypto snapshots
    conn.execute("""
        CREATE TABLE IF NOT EXISTS crypto_prices (
        "coin_id" VARCHAR,
        "symbol" VARCHAR,
        "snapshot_date" DATE,
        "price_usd" DOUBLE,
        "market_cap_usd" DOUBLE,
        "total_volume_usd" DOUBLE,
        "ingestion_time" TIMESTAMP
        );
    """)

    before_count = conn.execute("""
    SELECT COUNT(*)
    FROM crypto_prices
    """).fetchone()[0]

    # Business key:
    # A crypto snapshot is uniquely identified by
    # coin_id + snapshot_date.
    # Prevent duplicate loads when the pipeline is re-run.
    conn.execute("""
        INSERT INTO crypto_prices
        SELECT *
        FROM crypto_df cd
        WHERE NOT EXISTS (
        SELECT 1
        FROM crypto_prices cp
        WHERE cp.coin_id = cd.coin_id
        AND cp.snapshot_date = cd.snapshot_date

)
    """)
    after_count = conn.execute("""
    SELECT COUNT(*)
    FROM crypto_prices
    """).fetchone()[0]

    conn.close()

    rows_inserted = after_count - before_count
    logger.info(f"Rows inserted: {rows_inserted}")
    logger.info("DuckDB load completed")

# ---------------------------
# Neon Load
# ---------------------------


def load_to_neon(df):

    logger.info("Loading data into Neon")

    if not NEON_DATABASE_URL:
        raise RuntimeError("NEON_DATABASE_URL is not configured")

    conn = psycopg2.connect(NEON_DATABASE_URL)
    cur = conn.cursor()

    # Historical warehouse table storing daily crypto snapshots
    cur.execute("""
        CREATE TABLE IF NOT EXISTS crypto_prices (
            coin_id VARCHAR,
            symbol VARCHAR,
            snapshot_date DATE,
            price_usd DOUBLE PRECISION,
            market_cap_usd DOUBLE PRECISION,
            total_volume_usd DOUBLE PRECISION,
            ingestion_time TIMESTAMP
        );
    """)
    conn.commit()

    cur.execute("SELECT COUNT(*) FROM crypto_prices")
    before_count = cur.fetchone()[0]

    # Business key:
    # A crypto snapshot is uniquely identified by
    # coin_id + snapshot_date.
    # Prevent duplicate loads when the pipeline is re-run.
    for _, row in df.iterrows():
        cur.execute("""
            INSERT INTO crypto_prices
            (coin_id, symbol, snapshot_date, price_usd, market_cap_usd, total_volume_usd, ingestion_time)
            SELECT %s, %s, %s, %s, %s, %s, %s
            WHERE NOT EXISTS (
                SELECT 1
                FROM crypto_prices cp
                WHERE cp.coin_id = %s
                AND cp.snapshot_date = %s
            )
        """, (
            row['coin_id'], row['symbol'], row['snapshot_date'],
            row['price_usd'], row['market_cap_usd'],
            row['total_volume_usd'], row['ingestion_time'],
            row['coin_id'], row['snapshot_date']
        ))

    conn.commit()

    cur.execute("SELECT COUNT(*) FROM crypto_prices")
    after_count = cur.fetchone()[0]

    cur.close()
    conn.close()

    rows_inserted = after_count - before_count
    logger.info(f"Rows inserted: {rows_inserted}")
    logger.info("Neon load completed")


def upload_to_r2(
    file_path,
    snapshot_date
):

    # Try new config, fall back to old if needed (for old containers)
    try:
        from botocore import __version__ as botocore_version
        print(f"botocore version: {botocore_version}")
    except:
        pass

    try:
        s3_client = boto3.client(
            's3',
            endpoint_url=R2_ENDPOINT,
            aws_access_key_id=R2_ACCESS_KEY,
            aws_secret_access_key=R2_SECRET_KEY,
            region_name='auto',
            config=Config(
                request_checksum_calculation='when_required',
                response_checksum_validation='when_required',
            )
        )
    except TypeError:
        # Old botocore in Docker - use simple config
        print("Using fallback config for old botocore")
        s3_client = boto3.client(
            's3',
            endpoint_url=R2_ENDPOINT,
            aws_access_key_id=R2_ACCESS_KEY,
            aws_secret_access_key=R2_SECRET_KEY,
            region_name='auto',
            config=Config(signature_version='s3v4')
        )

    # Store files using date-based partitions to create
    # a scalable data lake structure
    r2_key = f"crypto/{snapshot_date.year}/{snapshot_date.month:02d}/{snapshot_date.day:02d}/crypto_prices_{snapshot_date}.parquet"

    logger.info(f"Uploading to R2: {r2_key}")
    s3_client.upload_file(str(file_path), R2_BUCKET, r2_key)
    logger.info(f"Upload successful: {r2_key}")
    return r2_key

# ---------------------------
# Main Pipeline
# ---------------------------


def run_pipeline_for_date(
    snapshot_date
):

    start_time = time.time()
    logger.info(f"=== pipeline started for {snapshot_date} ===")

# ---------------------------
# Session
# ---------------------------
    session = requests.Session()

    session.headers.update({
        "accept": "application/json"
    })
    api_date = snapshot_date.strftime("%d-%m-%Y")

    crypto_data = []

    for i, coin in enumerate(coins):
        if i > 0:
            logger.info(f"Waiting 15s before {coin} to avoid rate limit...")
            time.sleep(15)

        raw_data = extract_coin_data(
            coin,
            api_date,
            session
        )

        if raw_data:

            clean_data = transform_data(
                raw_data,
                snapshot_date
            )

            crypto_data.append(clean_data)

    crypto_df = pd.DataFrame(crypto_data)

    logger.info("Crypto data cleaning completed")

    # ---------------------------
    # Validate & Load
    # ---------------------------

    if validate_data(crypto_df):

        # ---------------------------
        # Save Parquet
        # ---------------------------

        # 1. Create data folder path
        DATA_DIR = "/data" if os.path.exists(
            "/data") else os.path.join(PROJECT_ROOT, "data")
        os.makedirs(DATA_DIR, exist_ok=True)  # create it if it doesn't exist

        # 2. Save inside data folder, not PROJECT_ROOT
        parquet_file = os.path.join(
            DATA_DIR, f"crypto_prices_{snapshot_date}.parquet")
        crypto_df.to_parquet(
            parquet_file,
            index=False
        )
        logger.info("Parquet file created")

        logger.info("uploading `crypto_prices.parquet` to cloudflare")
        upload_to_r2(parquet_file, snapshot_date)
        logger.info(f"{parquet_file} uploaded successfully to cloudflare")

        load_to_duckdb(crypto_df)
        load_to_neon(crypto_df)

        logger.info("Loaded to data warehouse local duckdb and Neon cloud")

    end_time = time.time()

    # Capture total execution time for monitoring
    # and performance tracking
    duration = round(end_time - start_time, 2)
    logger.info(f"pipeline duration for {snapshot_date}: {duration} seconds")
    logger.info("pipeline completed")


# run pipeline
if __name__ == "__main__":
    for d in DATES_TO_BACKFILL:
        run_pipeline_for_date(d)
    logger.info("ALL BACKFILL COMPLETED")
