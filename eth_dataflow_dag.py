from airflow import DAG
from airflow.providers.google.cloud.operators.datafusion import CloudDataFusionStartPipelineOperator
from datetime import datetime

with DAG("trigger_datafusion_pipeline", start_date=datetime(2026, 2, 8), schedule_interval="@daily") as dag:
    start_pipeline = CloudDataFusionStartPipelineOperator(
        pipeline_name="my_pipeline",
        instance_name="my-datafusion-instance",
        location="us-central1",
        namespace="default"
    )