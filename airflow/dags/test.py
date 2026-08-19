from databricks.sdk import WorkspaceClient
import os
w = WorkspaceClient(
    host=os.environ["DATABRICKS_HOST"],
    token=os.environ["DATABRICKS_TOKEN"]
    )
job_id = int(os.environ["DATABRICKS_CATALOG_INGEST_JOB_ID"])

run = w.jobs.run_now(job_id=job_id).result()
print(f"Databricks ingestion run {run.run_id} finished: {run.state.result_state}")
