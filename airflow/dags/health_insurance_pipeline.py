"""
健康保险：上传 CSV 至 HDFS → Spark 聚合 → 写入 data/spark_pipeline_output.json
在 Airflow UI 中手动触发（schedule_interval=None）。
"""
from __future__ import annotations

import os
import sys
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

DATA_DIR = Path("/opt/airflow/data")
LOCAL_CSV = DATA_DIR / "insurance_claims.csv"
HDFS_CSV = "/user/hdfs/insurance_claims.csv"
NAMENODE_WEB = os.environ.get("HDFS_NAMENODE_WEB", "http://namenode:9870")


def upload_to_hdfs() -> None:
    if not LOCAL_CSV.is_file():
        raise FileNotFoundError(
            f"缺少 {LOCAL_CSV}：请先在宿主机 ./data 放入 insurance_claims.csv，"
            "或启动 Django 一次以自动生成该文件。"
        )
    from hdfs import InsecureClient

    user = os.environ.get("HDFS_WEBHDFS_USER", "root")
    client = InsecureClient(NAMENODE_WEB, user=user)
    client.makedirs("/user/hdfs")
    client.upload(HDFS_CSV, str(LOCAL_CSV), overwrite=True)


def run_spark_aggregate() -> None:
    jobs = Path("/opt/airflow/jobs")
    if str(jobs) not in sys.path:
        sys.path.insert(0, str(jobs))
    from aggregate_insurance import run

    out = DATA_DIR / "spark_pipeline_output.json"
    run(
        hdfs_csv="hdfs://namenode:9000" + HDFS_CSV,
        output_json=str(out),
        master=os.environ.get("SPARK_MASTER", "local[2]"),
    )


default_args = {
    "owner": "insurance",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    dag_id="health_insurance_hdfs_spark",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=["hadoop", "spark", "hdfs", "insurance"],
) as dag:
    t_upload = PythonOperator(
        task_id="upload_csv_to_hdfs",
        python_callable=upload_to_hdfs,
    )
    t_spark = PythonOperator(
        task_id="spark_aggregate",
        python_callable=run_spark_aggregate,
    )
    t_upload >> t_spark
