"""Daily AML review queue. Only small metadata travels through XCom; data stays in /opt/lake."""
import os
import subprocess
from datetime import datetime, timedelta, timezone

from airflow.sdk import Param, dag, get_current_context, task, task_group

APP = os.environ.get("APP_DIR", "/opt/app")
LAKE = os.environ.get("LAKE_DIR", "/opt/lake")


def run_job(module, *args):
    subprocess.run(["python", "-m", f"jobs.{module}", *args, "--lake", LAKE], cwd=APP, check=True)


@dag(
    dag_id="aml_queue",
    schedule="0 8 * * *",  # 08:00 UTC, for the previous day
    start_date=datetime(2022, 9, 2, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    params={
        "date": Param(None, type=["null", "string"], description="event date, default: yesterday"),
        "as_of": Param(None, type=["null", "string"], description="e.g. 2022-09-03T09:30:00Z"),
    },
)
def aml_queue():
    @task
    def plan():
        context = get_current_context()
        params = context["params"]
        now = context.get("logical_date") or datetime.now(timezone.utc)
        date = params["date"] or (now - timedelta(days=1)).strftime("%Y-%m-%d")
        as_of = params["as_of"]
        if not as_of:  # 08:00 on the following day
            next_day = datetime.strptime(date, "%Y-%m-%d") + timedelta(days=1)
            as_of = next_day.strftime("%Y-%m-%dT08:00:00Z")
        run_id = f"{date}_asof_{as_of.replace('-', '').replace(':', '')}"
        return {"date": date, "as_of": as_of, "run_id": run_id}

    @task_group
    def bronze(meta):
        @task
        def ingest(meta):
            run_job("bronze", os.path.join(LAKE, "deliveries"), "--as-of", meta["as_of"])
            return meta
        return ingest(meta)

    @task_group
    def silver(meta):
        @task
        def build(meta):
            run_job("silver", "--run-id", meta["run_id"], "--as-of", meta["as_of"])
            return meta

        @task(retries=0)  # bad data does not get better by retrying
        def quality_gate(meta):
            run_job("quality", "--run-id", meta["run_id"], "--as-of", meta["as_of"])
            return meta
        return quality_gate(build(meta))

    @task_group
    def gold(meta):
        @task
        def summaries(meta):
            run_job("summaries", "--run-id", meta["run_id"], "--date", meta["date"])
            return meta

        @task
        def queue(meta):
            run_job("queue", "--run-id", meta["run_id"], "--date", meta["date"])
            return meta
        return queue(summaries(meta))

    @task_group
    def release(meta):
        @task
        def publish(meta):
            run_job("publish", "--run-id", meta["run_id"], "--date", meta["date"])
            return meta
        return publish(meta)

    release(gold(silver(bronze(plan()))))


aml_queue()
