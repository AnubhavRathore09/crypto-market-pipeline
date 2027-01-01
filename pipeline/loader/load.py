import glob
import hashlib
import logging
import os
import shutil
import time
from google.api_core.exceptions import Conflict
from google.cloud import bigquery

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("bq_loader")

P = os.environ["PROJECT"]
LOCATION = os.getenv("BQ_LOCATION", "asia-south1")
MAX_RETRIES = 3
bq = bigquery.Client(project=P, location=LOCATION)


def load_file(name: str, path: str) -> None:
    key = f"{name}/{os.path.basename(path)}"
    base_id = "load_" + hashlib.md5(key.encode()).hexdigest()
    cfg = bigquery.LoadJobConfig(
        source_format="PARQUET",
        write_disposition="WRITE_APPEND",
        time_partitioning=bigquery.TimePartitioning(
            field="event_time" if name == "trades" else "minute"
        ),
    )

    for attempt in range(1, MAX_RETRIES + 1):
        job_id = base_id if attempt == 1 else f"{base_id}_r{attempt}"
        try:
            with open(path, "rb") as fp:
                bq.load_table_from_file(
                    fp,
                    f"{P}.raw.{name}",
                    job_id=job_id,
                    job_config=cfg,
                ).result()
            log.info("Loaded %s (job_id=%s)", key, job_id)
            os.remove(path)
            return
        except Conflict:
            old = bq.get_job(job_id, location=LOCATION)
            try:
                old.result()
                log.info("Already loaded %s (job_id=%s)", key, job_id)
                os.remove(path)
                return
            except Exception as exc:
                log.warning(
                    "Previous job %s failed for %s (%s); retrying (%d/%d)",
                    job_id, key, exc, attempt, MAX_RETRIES,
                )
        except Exception as exc:
            log.warning(
                "Load failed for %s attempt %d/%d: %s",
                key, attempt, MAX_RETRIES, exc,
            )

        if attempt < MAX_RETRIES:
            time.sleep(2 ** attempt)

    quarantine_dir = os.path.join("data", "failed", name)
    os.makedirs(quarantine_dir, exist_ok=True)
    dest = os.path.join(quarantine_dir, os.path.basename(path))
    shutil.move(path, dest)
    log.error("Quarantined %s -> %s after %d attempts", key, dest, MAX_RETRIES)


def main() -> None:
    for name in ("trades", "candles"):
        for f in sorted(glob.glob(f"data/{name}/*.parquet")):
            if time.time() - os.path.getmtime(f) < 120:
                continue  # may still be writing
            load_file(name, f)


if __name__ == "__main__":
    main()
