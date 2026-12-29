"""
### Runs a dbt Core project as a task group with Cosmos

Each dbt model becomes an Airflow task, followed by its tests.
dbt runs in its own virtual environment. The database credentials
come from environment variables (see profiles.yml).
"""

from datetime import datetime, timedelta, timezone
from common.alerts import notify_failure

from airflow.sdk import dag
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from common.assets import entsoe_data
# The path to the dbt project
DBT_PROJECT_PATH = "/opt/airflow/dbt/sovereign"

profile_config = ProfileConfig(
    profile_name="sovereign",
    target_name="dev",
    profiles_yml_filepath=f"{DBT_PROJECT_PATH}/profiles.yml",
)

# The path where Cosmos will find the dbt executable
execution_config = ExecutionConfig(
     dbt_executable_path="/opt/airflow/dbt_venv/bin/dbt"
 )


@dag(
    schedule=[entsoe_data],
    start_date=datetime(2026, 12, 20, tzinfo=timezone.utc),
    catchup=False,
    tags=["dbt"],
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": notify_failure,
    },
)
def dbt_sovereign():
    transform_data = DbtTaskGroup(
        group_id="transform_data",
        project_config=ProjectConfig(DBT_PROJECT_PATH),
        profile_config=profile_config,
        # your execution config if you are using a virtual environment
        execution_config=execution_config,
    )

dbt_sovereign()