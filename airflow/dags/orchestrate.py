import os
from databricks.sdk import WorkspaceClient
from airflow.sdk import dag, task
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
import time
import pendulum

@dag(   
        dag_id="orchestrate",
        schedule="@hourly",
        catchup=False,
        start_date=pendulum.datetime(2026,8,20, tz="UTC")
    )

def orchestrate():
    @task
    def ingest_cdc():
        w = WorkspaceClient()
        job_id = int(os.environ["DATABRICKS_CATALOG_INGEST_JOB_ID"])

        job_trigger = w.jobs.run_now(job_id=job_id)
        while True:
            job_run = w.jobs.get_run(job_trigger.run_id)
            print(f"Job run status: {job_run.state.life_cycle_state}, result state: {job_run.state.result_state}")
            if job_run.state.life_cycle_state in [RunLifeCycleState.TERMINATED, RunLifeCycleState.SKIPPED, RunLifeCycleState.INTERNAL_ERROR]:
                if job_run.state.result_state == RunResultState.SUCCESS:
                    print("Job completed successfully!")
                    break
                else:
                    raise Exception(f"Job failed with state: {job_run.state.result_state}")
            time.sleep(10)
        return "CDC Ingestion completed"

    @task.bash
    def source_dbt():
        return "cd /opt/airflow/walmart_project && dbt source freshness"

    @task.bash
    def silver_technical():
        return "cd /opt/airflow/walmart_project && dbt run -s 'silver_technical'"

    @task.bash
    def silver_technical_test():
        return "cd /opt/airflow/walmart_project && dbt test -s 'silver_technical'"

    @task.bash
    def silver_business():
        return "cd /opt/airflow/walmart_project && dbt test -s 'silver_business'"

    @task.bash
    def gold_ephemeral():
        return "cd /opt/airflow/walmart_project && dbt test -s 'gold/ephemeral'"

    @task.bash
    def gold_dimensions():
        return "cd /opt/airflow/walmart_project && dbt snapshot"

    @task.bash
    def gold_fact():
        return "cd /opt/airflow/walmart_project && dbt test -s 'gold/fact'"

    ingest_cdc() >> source_dbt() >> silver_technical() >> silver_technical_test() >> silver_business() >> gold_ephemeral() >> gold_dimensions() >> gold_fact()

orchestrate()
