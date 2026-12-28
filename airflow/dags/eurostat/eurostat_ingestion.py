import csv
from datetime import datetime, timezone, timedelta
from pathlib import Path

import requests
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

from common.alerts import notify_failure

BASE_URL = "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data"
TMP_DIR = Path("/tmp/eurostat")
CONN_ID = "warehouse_db"

# Un dataset = one line.
DATASETS = {
    "nrg_ind_id": "@monthly",       # energy dependency
    "nrg_cb_pem": "@weekly",        # energy generation
    "isoc_cicce_use": "@monthly",   # cloud service use
}


def make_eurostat_dag(dataset: str, schedule: str):

    @dag(
        dag_id=f"eurostat_{dataset}",
        schedule=schedule,
        start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
        catchup=False,
        tags=["eurostat", "raw"],
        default_args= {
            "retries": 3,
            "retry_delay":timedelta(minutes=5),
            "on_failure_callback": notify_failure,
        },
    )
    def eurostat_ingestion():

        @task
        def extract() -> str:
            TMP_DIR.mkdir(parents=True, exist_ok=True)
            path = TMP_DIR / f"{dataset}.csv"
            url = f"{BASE_URL}/{dataset}?format=SDMX-CSV"  #

            with requests.get(url, stream=True, timeout=300) as response:
                response.raise_for_status()
                with open(path, "wb") as f:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        f.write(chunk)

            return str(path)

        @task
        def load(path: str) -> int:
            with open(path, encoding="utf-8") as f:
                header = next(csv.reader(f))

            columns = [h.strip().lower().replace(" ", "_") for h in header]
            columns_sql = ", ".join(f'"{c}" TEXT' for c in columns)

            print(columns)
            print(columns_sql)
            table = f"raw.eurostat_{dataset}"
            columns_list = ", ".join(f'"{c}"' for c in columns)

            hook = PostgresHook(postgres_conn_id=CONN_ID)
            conn = hook.get_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute("CREATE SCHEMA IF NOT EXISTS raw;")
                    cur.execute(
                        f"CREATE TABLE IF NOT EXISTS {table} ({columns_sql}, "
                        "_loaded_at TIMESTAMPTZ DEFAULT now());"
                    )
                    cur.execute(f"TRUNCATE {table};")
                    with open(path, "rb") as f:
                        with cur.copy(
                            f"COPY {table} ({columns_list}) "
                            "FROM STDIN WITH (FORMAT csv, HEADER true)"
                        ) as copy:
                            while chunk := f.read(1024 * 1024):
                                copy.write(chunk)
                    cur.execute(f"SELECT COUNT(*) FROM {table};")
                    row_count = cur.fetchone()[0]
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
            return row_count
        load(extract())

    return eurostat_ingestion()

for _dataset, _schedule in DATASETS.items():
    globals()[f"eurostat_{_dataset}"]= make_eurostat_dag(_dataset, _schedule)