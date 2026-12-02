import logging
from datetime import datetime, timezone
from random import choice
from time import sleep

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from airflow.sdk import DAG, Param


CONNECTION = "olympics_mysql"
MEDALS = ("Bronze", "Silver", "Gold")
MAX_AGE_SECONDS = 30
LOG = logging.getLogger(__name__)

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS olympic_dataset.medal_counts (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    medal_type VARCHAR(12) NOT NULL,
    `count` BIGINT UNSIGNED NOT NULL,
    created_at DATETIME(6) NOT NULL,
    run_id VARCHAR(250) NOT NULL UNIQUE
)
"""

INSERT_COUNT = """
INSERT INTO olympic_dataset.medal_counts (medal_type, `count`, created_at, run_id)
SELECT %(medal)s, COUNT(*), UTC_TIMESTAMP(6), %(run_id)s
FROM olympic_dataset.athlete_event_results
WHERE medal = %(medal)s
ON DUPLICATE KEY UPDATE created_at = medal_counts.created_at
"""

NEWEST_AGE = """
SELECT TIMESTAMPDIFF(MICROSECOND, created_at, UTC_TIMESTAMP(6)) / 1000000.0
FROM (
    SELECT created_at, run_id
    FROM olympic_dataset.medal_counts
    ORDER BY created_at DESC, id DESC
    LIMIT 1
) AS newest
WHERE run_id = %(run_id)s
"""


def pick_medal(params):
    medal = params["medal_override"] or choice(MEDALS)
    LOG.info("Selected medal: %s", medal)
    return medal


def pick_medal_task(ti):
    return f"calc_{ti.xcom_pull(task_ids='pick_medal').lower()}"


def delay(seconds):
    LOG.info("Sleeping for %s seconds", seconds)
    sleep(seconds)


def stale(age):
    LOG.info("Newest row age: %.3f seconds; allowed range: 0–%s", age, MAX_AGE_SECONDS)
    return not 0 <= age <= MAX_AGE_SECONDS


def fresh(age):
    return 0 <= age <= MAX_AGE_SECONDS


with DAG(
    dag_id="olympic_medals",
    description="Count one medal type in MySQL and check that the newest row is fresh.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    render_template_as_native_obj=True,
    params={
        "delay_seconds": Param(1, type="integer", minimum=0, maximum=300),
        "medal_override": Param(None, type=["null", "string"], enum=[None, *MEDALS]),
    },
    tags=["goit", "mysql"],
) as dag:
    create = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=CONNECTION,
        sql=CREATE_TABLE,
    )
    choose = PythonOperator(task_id="pick_medal", python_callable=pick_medal)
    branch = BranchPythonOperator(task_id="pick_medal_task", python_callable=pick_medal_task)

    counts = [
        SQLExecuteQueryOperator(
            task_id=f"calc_{medal.lower()}",
            conn_id=CONNECTION,
            sql=INSERT_COUNT,
            parameters={"medal": medal, "run_id": "{{ run_id }}"},
            do_xcom_push=False,
        )
        for medal in MEDALS
    ]
    wait = PythonOperator(
        task_id="generate_delay",
        python_callable=delay,
        op_kwargs={"seconds": "{{ params.delay_seconds }}"},
        trigger_rule="none_failed_min_one_success",
    )
    check = SqlSensor(
        task_id="check_for_correctness",
        conn_id=CONNECTION,
        sql=NEWEST_AGE,
        parameters={"run_id": "{{ run_id }}"},
        success=fresh,
        failure=stale,
        fail_on_empty=True,
        timeout=10,
        retries=0,
    )

    create >> choose >> branch >> counts >> wait >> check
