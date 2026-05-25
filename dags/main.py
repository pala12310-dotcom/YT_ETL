from airflow import DAG
import pendulum # for timezones
from datetime import datetime, timedelta
from api.video_stats import get_playlist_id, get_video_ids, extract_video_data, save_to_json

from datawarehouse.dwh import core_table, staging_table
from dataquality.soda import yt_elt_data_quality

# Define the local timezone
local_tz = pendulum.timezone("Europe/Lisbon")

# Default Args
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
    "start_date": datetime(2025, 1, 1, tzinfo=local_tz),
    # 'end_date': datetime(2030, 12, 31, tzinfo=local_tz),
}

staging_schema = "staging"
core_schema = "core"

with DAG(
    dag_id='produce_json',
    default_args=default_args,
    description='DAG to produce JSON file with raw data',
    schedule='0 14 * * *',
    catchup=False,
) as dag:
    
    # Define tasks
    playlist_id = get_playlist_id()
    video_ids = get_video_ids(playlist_id)
    extract_data = extract_video_data(video_ids)
    save_to_json_task = save_to_json(extract_data)

    # Define dependencies
    playlist_id >> video_ids >> extract_data >> save_to_json_task

with DAG(
    dag_id='update_db',
    default_args = default_args,
    description='DAG to process JSON file and insert data into both stagin and core schemas',
    schedule='0 15 * * *',#run at 2pm,
    catchup=False#don't catch up form previous data 
) as dag:
    #define tasks
    update_staging = staging_table()
    update_core = core_table()
     #define dependencies
    update_staging >> update_core

with DAG(
    dag_id='data_quality',
    default_args = default_args,
    description='run a data quality check on core and staging schema',
    schedule='0 16 * * *',#run at 2pm,
    catchup=False#don't catch up form previous data 
) as dag:
    #define tasks
    soda_validating_staging = yt_elt_data_quality(staging_schema)
    soda_validating_core = yt_elt_data_quality(core_schema)

    #set-up dependencies
    soda_validating_staging >> soda_validating_core