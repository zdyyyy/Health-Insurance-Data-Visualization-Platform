"""
由 Airflow DAG 调用：从 HDFS 读 CSV，用 Spark 聚合后写入共享卷 JSON（供 Django 展示管道状态）。
也可本地调试：python aggregate_insurance.py
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path


def run(
    hdfs_csv: str | None = None,
    output_json: str | None = None,
    master: str | None = None,
) -> dict:
    hdfs_csv = hdfs_csv or os.environ.get(
        "HDFS_INSURANCE_CSV", "hdfs://namenode:9000/user/hdfs/insurance_claims.csv"
    )
    output_json = output_json or os.environ.get(
        "PIPELINE_OUTPUT_JSON", "/opt/airflow/data/spark_pipeline_output.json"
    )
    master = master or os.environ.get("SPARK_MASTER", "local[2]")

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (
        SparkSession.builder.appName("health_insurance_aggregate")
        .master(master)
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        .getOrCreate()
    )
    try:
        df = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(hdfs_csv)
        )
        total = df.count()
        if total == 0:
            summary = {
                "engine": "pyspark",
                "master": master,
                "hdfs_source": hdfs_csv,
                "row_count": 0,
                "avg_age": 0.0,
                "avg_annual_premium": 0.0,
                "avg_claim_amount": 0.0,
                "by_region": [],
            }
        else:
            def _avg(col: str) -> float:
                row = df.select(F.avg(col)).collect()[0][0]
                return float(row) if row is not None else 0.0

            summary = {
                "engine": "pyspark",
                "master": master,
                "hdfs_source": hdfs_csv,
                "row_count": int(total),
                "avg_age": _avg("age"),
                "avg_annual_premium": _avg("annual_premium"),
                "avg_claim_amount": _avg("claim_amount"),
            }
            region_rows = (
                df.groupBy("region")
                .agg(
                    F.count("*").alias("cnt"),
                    F.avg("annual_premium").alias("avg_premium"),
                    F.avg("claim_amount").alias("avg_claim"),
                )
                .collect()
            )
            summary["by_region"] = [
                {
                    "region": r["region"],
                    "count": int(r["cnt"]),
                    "avg_annual_premium": float(r["avg_premium"] or 0),
                    "avg_claim_amount": float(r["avg_claim"] or 0),
                }
                for r in region_rows
            ]

        out = Path(output_json)
        out.parent.mkdir(parents=True, exist_ok=True)
        with out.open("w", encoding="utf-8") as f:
            json.dump(summary, f, ensure_ascii=False, indent=2)
        return summary
    finally:
        spark.stop()


def main() -> None:
    hdfs_csv = sys.argv[1] if len(sys.argv) > 1 else None
    output_json = sys.argv[2] if len(sys.argv) > 2 else None
    master = sys.argv[3] if len(sys.argv) > 3 else None
    run(hdfs_csv=hdfs_csv, output_json=output_json, master=master)


if __name__ == "__main__":
    main()
