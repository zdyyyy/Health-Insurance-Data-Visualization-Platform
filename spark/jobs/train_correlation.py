"""
计算数值特征的相关矩阵（Pearson），结果写入 JSON。
默认特征列: age, annual_premium, claim_amount, smoker
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.stat import Correlation
from pyspark.sql import SparkSession


DEFAULT_NUMERIC = ["age", "annual_premium", "claim_amount", "smoker"]


def main() -> None:
    parser = argparse.ArgumentParser(description="相关性矩阵（Pearson）")
    parser.add_argument("--input", required=True, help="Parquet 或 CSV 路径")
    parser.add_argument(
        "--output",
        required=True,
        help="输出 JSON 路径（含 labels 与 matrix）",
    )
    parser.add_argument(
        "--cols",
        default=",".join(DEFAULT_NUMERIC),
        help="逗号分隔数值列名",
    )
    parser.add_argument(
        "--master",
        default=os.environ.get("SPARK_MASTER", "local[*]"),
    )
    args = parser.parse_args()

    cols = [c.strip() for c in args.cols.split(",") if c.strip()]

    spark = (
        SparkSession.builder.appName("train_correlation")
        .master(args.master)
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        .getOrCreate()
    )
    try:
        path = args.input
        if path.rstrip("/").endswith(".csv"):
            df = spark.read.option("header", True).option("inferSchema", True).csv(
                path
            )
        else:
            df = spark.read.parquet(path)

        for c in cols:
            if c not in df.columns:
                raise ValueError(f"缺少列: {c}")

        assembler = VectorAssembler(
            inputCols=cols, outputCol="features", handleInvalid="skip"
        )
        dfv = assembler.transform(df).select("features")
        mat = Correlation.corr(dfv, "features", "pearson").head()[0]
        arr = mat.toArray()
        n = len(cols)
        matrix = [[float(arr[i, j]) for j in range(n)] for i in range(n)]

        out = {
            "method": "pearson",
            "labels": cols,
            "matrix": matrix,
            "row_count": df.count(),
        }
        p = Path(args.output)
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False, indent=2)
        print(f"已写入: {args.output}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
