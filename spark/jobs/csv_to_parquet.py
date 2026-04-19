"""
将健康险 CSV 转为 Parquet（支持本地路径或 hdfs://）。
用法:
  python csv_to_parquet.py --input ./data/insurance_claims.csv --output ./data/insurance_claims.parquet
  python csv_to_parquet.py --input hdfs://namenode:9000/user/hdfs/insurance_claims.csv --output hdfs://namenode:9000/user/hdfs/insurance_claims.parquet
"""
from __future__ import annotations

import argparse
import os

from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser(description="CSV → Parquet")
    parser.add_argument("--input", required=True, help="输入 CSV 路径")
    parser.add_argument("--output", required=True, help="输出 Parquet 目录路径")
    parser.add_argument(
        "--master",
        default=os.environ.get("SPARK_MASTER", "local[*]"),
        help="Spark master，默认 local[*] 或环境变量 SPARK_MASTER",
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("csv_to_parquet")
        .master(args.master)
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        .getOrCreate()
    )
    try:
        df = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(args.input)
        )
        n = df.count()
        df.write.mode("overwrite").parquet(args.output)
        print(f"写入完成: {args.output}，行数={n}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
