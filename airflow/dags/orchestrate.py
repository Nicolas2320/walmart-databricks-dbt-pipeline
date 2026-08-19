from airflow.sdk import dag, task

@dag
def orchestrate():
    @task
    def ingest_cdc():
        return "CDC data ingested"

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
