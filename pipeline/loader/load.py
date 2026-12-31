import os
import time
import glob
import hashlib
from google.cloud import bigquery
from google.api_core.exceptions import Conflict

P = os.environ["PROJECT"]
bq = bigquery.Client(project=P, location="asia-south1")

for name in ("trades", "candles"):
    for f in glob.glob(f"data/{name}/*.parquet"):
        if time.time() - os.path.getmtime(f) < 120:
            continue  # may still be writing
        key = f"{name}/{os.path.basename(f)}"
        cfg = bigquery.LoadJobConfig(
            source_format="PARQUET",
            write_disposition="WRITE_APPEND",
            time_partitioning=bigquery.TimePartitioning(
                field="event_time" if name == "trades" else "minute"
            ),
        )
        job_id = "load_" + hashlib.md5(key.encode()).hexdigest()
        try:
            with open(f, "rb") as fp:
                bq.load_table_from_file(
                    fp,
                    f"{P}.raw.{name}",
                    job_id=job_id,
                    job_config=cfg,
                ).result()
        except Conflict:
            old = bq.get_job(job_id, location="asia-south1")
            old.result()  # raises if it had failed
        print(f"Loaded {key}")
        os.remove(f)
