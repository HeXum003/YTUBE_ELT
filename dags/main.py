from datetime import datetime, timedelta

import pendulum
from api.video_stats import get_video_id, get_video_stats, save_to_json
from airflow import DAG
import pendulum
from datetime import datetime, timedelta
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from api.video_stats import *

from datawarehouse.dwh import staging_table, core_table
from datawarehouse.dwh import *
from dataquality.soda import yt_elt_data_quality


local_tz = pendulum.timezone("Asia/Kolkata")
# Variables Defined
staging_schema = "staging"
core_schema = "core"

default_args = {
    "owner": "dataengineers",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "email": "data@engineers.com",
    # 'retries': 1,
    # 'retry_delay': timedelta(minutes=5),
    "max_active_runs": 1,
    "dagrun_timeout": timedelta(hours=1),
    "start_date": datetime(2026, 1, 1, tzinfo=local_tz),
    # 'end_date': datetime(2030, 12, 31, tzinfo=local_tz),
}
# 1
with DAG(
    dag_id="produce_json",
    default_args = default_args,
    description="Produce a JSON file with YouTube video statistics",
    schedule="0 14 * * *",
    catchup=False,
)as dag:
    fetch_video_ids = get_video_id("pc build", limit=20)
    fetch_video_stats = get_video_stats(fetch_video_ids)
    write_video_stats = save_to_json(fetch_video_stats)

    trigger_update_db = TriggerDagRunOperator(
        task_id = "trigger_update_db",
        trigger_dag_id = "update_db",
    )

    fetch_video_ids >> fetch_video_stats >> write_video_stats >> trigger_update_db
# 2
with DAG(
    dag_id="update_db",
    default_args = default_args,
    description="DAG to Process JSON File and Insert Data into Both Staging and Core Schema",
    schedule=None,
    catchup=False,
) as dag:
    # Define Tasks
    update_staging = staging_table()
    update_core = core_table()

    trigger_data_quality = TriggerDagRunOperator(
        task_id = "trigger_data_quality",
        trigger_dag_id = "data_quality",
    )

    update_staging >> update_core >> trigger_data_quality

# 3
with DAG(
    dag_id="data_quality",
    default_args = default_args,
    description="DAG to check data quality on both schema layers in database",
    schedule=None,
    catchup=False,
) as dag:
    # Define Tasks
    soda_scan_staging = yt_elt_data_quality(staging_schema)
    soda_scan_core = yt_elt_data_quality(core_schema)

    soda_scan_staging >> soda_scan_core