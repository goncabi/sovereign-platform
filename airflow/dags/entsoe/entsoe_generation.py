from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from airflow.sdk import dag, task, Variable

import xml.etree.ElementTree as ET

from airflow.providers.postgres.hooks.postgres import PostgresHook

from common.alerts import notify_failure
from common.assets import entsoe_data


from airflow.sdk import DAG, Asset


NS = {"ns": "urn:iec62325.351:tc57wg16:451-6:generationloaddocument:3:0"}
BASE_URL = "https://web-api.tp.entsoe.eu/api"
TMP_DIR = Path("/tmp/entsoe")
CONN_ID = "warehouse_db"
ZONES = {
    "DE": "10Y1001A1001A83F",
    "ES": "10YES-REE------0",
    "PL": "10YPL-AREA-----S",
    "FR": "10YFR-RTE------C"
}
COLUMNS = ["zone", "window_start", "psr_type", "direction",
           "period_start", "period_end", "resolution", "position", "quantity", "unit"]

@dag(
    dag_id="entsoe_actual_generation",
    schedule="0 12 * * *",
    start_date=datetime(2026, 12, 20, tzinfo=timezone.utc),
    catchup=False,
    tags=["entsoe", "raw"],
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": notify_failure,
    },
)
def entsoe_actual_generation():

    @task
    def extract(zone: str, days_back: int, data_interval_start=None, data_interval_end=None) -> str:
        # ENTSO-E publishes some series more than a day late,
        # so each run requests the last few days again (see days_back below).

        # Start of the run day (00:00 UTC)
        midnight = data_interval_end.replace(hour=0, minute=0, second=0, microsecond=0)
        # Requested day: from start_dt to end_dt, midnight to midnight
        start_dt = midnight - timedelta(days=days_back)
        end_dt = start_dt + timedelta(days=1)

        # Date format required by the API: YYYYMMDDHHMM
        start = start_dt.strftime("%Y%m%d%H%M")
        end = end_dt.strftime("%Y%m%d%H%M")
        # params dictionary as in curl
        params = {
            "securityToken": Variable.get("entsoe_api_token"),
            "documentType": "A75",
            "processType": "A16",
            "in_Domain": ZONES[zone],
            "periodStart": start,
            "periodEnd": end,
        }
        # requests.get(BASE_URL, params=params, timeout=60)
        #         and  raise_for_status()
        response = requests.get(BASE_URL, params=params, timeout=60)
        if not response.ok:
            raise RuntimeError(
                f"ENTSO-E API error {response.status_code} for {zone} {start}"
            ) from None
        # "No data" comes with HTTP 200: fail here so that the retry requests it again
        if b"Acknowledgement_MarketDocument" in response.content:
            raise RuntimeError(f"ENTSO-E returned no data for {zone} {start}")
        # save response.content in TMP_DIR / f"{zone}_{start}.xml"
        TMP_DIR.mkdir(parents=True, exist_ok=True)
        path = TMP_DIR / f"{zone}_{start}.xml"
        path.write_bytes(response.content)

        # return path as str
        return str(path)

    @task
    def load(path: str) -> int:
        path = Path(path)
        zone, window_start = path.stem.split("_")   # "DE_202612210000" → "DE", "202612210000"
        root = ET.parse(path).getroot()

        # if there is no data, the API returns an Acknowledgement instead of data
        if root.tag.endswith("Acknowledgement_MarketDocument"):
            print(f"No data for {zone} {window_start}")
            return 0

        rows = []
        for ts in root.findall("ns:TimeSeries", NS):
            psr_type = ts.find('ns:MktPSRType/ns:psrType', NS).text
            in_ = ts.find('ns:inBiddingZone_Domain.mRID', NS)
            direction = "generation" if in_ is not None else "consumption"
            unit = ts.find('ns:quantity_Measure_Unit.name', NS).text
            for period in ts.findall("ns:Period", NS):
                # period_start (timeInterval/start) and resolution
                period_start = period.find('ns:timeInterval/ns:start', NS).text
                period_end = period.find('ns:timeInterval/ns:end', NS).text
                resolution = period.find('ns:resolution', NS).text
                for point in period.findall("ns:Point", NS):
                    # position and quantity, append the row
                    position = point.find('ns:position', NS).text
                    quantity = point.find('ns:quantity', NS).text
                    rows.append((zone, window_start, psr_type, direction,
                                  period_start, period_end, resolution, position, quantity, unit))

        columns_sql = ", ".join(f'"{c}" TEXT' for c in COLUMNS)
        columns_list = ", ".join(f'"{c}"' for c in COLUMNS)
        table = "raw.entsoe_actual_generation"

        hook = PostgresHook(postgres_conn_id=CONN_ID)
        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE SCHEMA IF NOT EXISTS raw;")
                cur.execute(
                    f"CREATE TABLE IF NOT EXISTS {table} ({columns_sql}, "
                    "_loaded_at TIMESTAMPTZ DEFAULT now());"
                    )
                cur.execute(
                    f"DELETE FROM {table} WHERE zone = %s AND window_start = %s",
                    (zone, window_start)
                )
                placeholders = ", ".join(["%s"] * len(COLUMNS))
                cur.executemany(
                    f"INSERT INTO {table} ({columns_list}) VALUES ({placeholders})",
                    rows
                )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        print(f"{zone}: {len(rows)} rows loaded")
        return len(rows)

    @task(outlets=[entsoe_data])
    def data_ready():
        print(f"New data available: {entsoe_data.name}")

    # One task per zone and day: 4 zones x 3 days = 12
    paths = extract.expand(zone=list(ZONES.keys()), days_back=[1, 2, 3])
    loaded =load.expand(path=paths)


    loaded >> data_ready()


entsoe_actual_generation()