from datetime import datetime, timezone

from airflow.sdk import dag, task

from common.alerts import notify_failure


@dag(
    dag_id="alert_test",
    schedule=None,
    start_date=datetime(2026, 12, 28, tzinfo=timezone.utc),
    tags=["test"],
    default_args={"retries": 0, "on_failure_callback": notify_failure},
)
def alert_test():

    @task
    def fail_on_purpose():
        raise RuntimeError("Forced failure to test the alert")

    fail_on_purpose()


alert_test()