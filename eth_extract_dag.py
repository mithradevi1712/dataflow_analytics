from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import ccxt
import pandas as pd
from google.cloud import storage

# ----------------------
# Config
# ----------------------
EXCHANGE_ID = "binance"
SYMBOL = "ETH/USDT"
TIMEFRAME = "1h"
GCS_BUCKET = "ccxtanalyticsbucket"
GCS_FILE_PATH = "eth/eth_ohlcv_this_week.csv"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2026, 2, 8),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# dag = DAG(
#     "eth_extract_dag",
#     default_args=default_args,
#     schedule_interval="@weekly",
#     catchup=False
# )

# ----------------------
# Extract function
# ----------------------
def extract_eth_ohlcv_to_gcs():
    exchange = getattr(ccxt, EXCHANGE_ID)({"enableRateLimit": True})
    now_utc = datetime.utcnow()
    start_of_week = now_utc - timedelta(days=now_utc.weekday())
    start_of_week = start_of_week.replace(hour=0, minute=0, second=0, microsecond=0)
    since_ms = int(start_of_week.timestamp() * 1000)

    all_ohlcv = []
    while True:
        ohlcv = exchange.fetch_ohlcv(SYMBOL, TIMEFRAME, since=since_ms, limit=1000)
        if not ohlcv:
            break
        all_ohlcv.extend(ohlcv)
        since_ms = ohlcv[-1][0] + 1
        if len(ohlcv) < 1000:
            break

    df = pd.DataFrame(all_ohlcv, columns=["timestamp","open","high","low","close","volume"])
    df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", utc=True)
    df["symbol"] = SYMBOL
    df["exchange"] = EXCHANGE_ID

    # Save to GCS
    client = storage.Client()
    bucket = client.get_bucket(GCS_BUCKET)
    bucket.blob(GCS_FILE_PATH).upload_from_string(df.to_csv(index=False), "text/csv")
    print(f"Uploaded {len(df)} rows to gs://{GCS_BUCKET}/{GCS_FILE_PATH}")

extract_task = PythonOperator(
    task_id="extract_eth_to_gcs",
    python_callable=extract_eth_ohlcv_to_gcs,
    dag=dag
)

