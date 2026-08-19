import os

from airflow.sdk import dag, task


@dag(schedule="@hourly", catchup=False)
def orchestrate():
    @task
    def ingest_cdc():
        from databricks.sdk import WorkspaceClient

        w = WorkspaceClient()  # reads DATABRICKS_HOST / DATABRICKS_TOKEN from env
        job_id = int(os.environ["DATABRICKS_CATALOG_INGEST_JOB_ID"])

        run = w.jobs.run_now(job_id=job_id).result()
        print(f"Databricks ingestion run {run.run_id} finished: {run.state.result_state}")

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
