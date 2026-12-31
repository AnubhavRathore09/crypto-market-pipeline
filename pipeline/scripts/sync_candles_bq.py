import json
import os
import urllib.request
from datetime import datetime, timezone

from google.cloud import bigquery
from google.oauth2 import service_account

PROJECT_ID = "project-07361b20-6c8d-4869-804"
TABLE_ID = f"{PROJECT_ID}.analytics.mart_candles_1m"
PAIRS = [
    "BTC-USD",
    "ETH-USD",
    "SOL-USD",
    "XRP-USD",
    "DOGE-USD",
    "ADA-USD",
    "AVAX-USD",
]


def get_client() -> bigquery.Client:
    sa_json = os.environ["GCP_SA_KEY"]
    info = json.loads(sa_json)
    creds = service_account.Credentials.from_service_account_info(info)
    return bigquery.Client(project=PROJECT_ID, credentials=creds)


def fetch_recent_candles(product_id: str, limit: int = 10) -> list[dict]:
    url = f"https://api.exchange.coinbase.com/products/{product_id}/candles?granularity=60"
    req = urllib.request.Request(url, headers={"User-Agent": "crypto-pipeline-demo/1.0"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        raw = json.loads(resp.read().decode("utf-8"))

    rows = []
    for entry in raw[:limit]:
        ts, low, high, open_p, close_p, vol = entry
        minute_dt = datetime.fromtimestamp(ts, tz=timezone.utc)
        rows.append(
            {
                "product_id": product_id,
                "minute": minute_dt.isoformat(),
                "open_price": float(open_p),
                "high_price": float(high),
                "low_price": float(low),
                "close_price": float(close_p),
                "volume": float(vol),
                "trade_count": 0,
            }
        )
    return rows


def get_existing_keys(client: bigquery.Client) -> set[tuple[str, str]]:
    sql = f"""
        SELECT product_id, CAST(minute AS TIMESTAMP) AS minute
        FROM `{TABLE_ID}`
        WHERE minute >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 HOUR)
    """
    existing = set()
    for row in client.query(sql).result():
        ts_str = row.minute.astimezone(timezone.utc).isoformat()
        existing.add((row.product_id, ts_str))
    return existing


def main() -> None:
    client = get_client()
    all_rows = []
    for pair in PAIRS:
        try:
            all_rows.extend(fetch_recent_candles(pair, limit=10))
        except Exception as e:
            print(f"Failed to fetch {pair}: {e}")

    if not all_rows:
        print("No rows fetched.")
        return

    existing = get_existing_keys(client)
    new_rows = [r for r in all_rows if (r["product_id"], r["minute"]) not in existing]

    if not new_rows:
        print("All fetched candles already exist in BigQuery. Nothing to append.")
        return

    schema = [
        bigquery.SchemaField("product_id", "STRING"),
        bigquery.SchemaField("minute", "TIMESTAMP"),
        bigquery.SchemaField("open_price", "FLOAT"),
        bigquery.SchemaField("high_price", "FLOAT"),
        bigquery.SchemaField("low_price", "FLOAT"),
        bigquery.SchemaField("close_price", "FLOAT"),
        bigquery.SchemaField("volume", "FLOAT"),
        bigquery.SchemaField("trade_count", "INTEGER"),
    ]
    job_cfg = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )
    client.load_table_from_json(new_rows, TABLE_ID, job_config=job_cfg).result()
    print(f"Appended {len(new_rows)} new candles into {TABLE_ID}.")


if __name__ == "__main__":
    main()
