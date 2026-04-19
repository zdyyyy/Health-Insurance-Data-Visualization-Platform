"""
K-Means 聚类（特征: age, annual_premium, claim_amount）。
输出带 prediction 列的 Parquet，可选导出聚类中心 JSON。
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession


FEATURE_COLS = ["age", "annual_premium", "claim_amount"]


def main() -> None:
    parser = argparse.ArgumentParser(description="K-Means 聚类训练")
    parser.add_argument("--input", required=True, help="输入 Parquet 或 CSV 路径")
    parser.add_argument(
        "--output",
        required=True,
        help="输出 Parquet 路径（含 prediction 列）",
    )
    parser.add_argument(
        "--centers-json",
        default="",
        help="可选：聚类中心写入该 JSON 文件",
    )
    parser.add_argument("--k", type=int, default=3, help="簇数量")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument(
        "--master",
        default=os.environ.get("SPARK_MASTER", "local[*]"),
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("train_cluster_kmeans")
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

        for c in FEATURE_COLS:
            if c not in df.columns:
                raise ValueError(f"缺少列: {c}")

        assembler = VectorAssembler(
            inputCols=FEATURE_COLS, outputCol="features", handleInvalid="skip"
        )
        kmeans = KMeans(k=args.k, seed=args.seed, featuresCol="features", predictionCol="prediction")
        model = Pipeline(stages=[assembler, kmeans]).fit(df)
        clustered = model.transform(df)

        clustered.write.mode("overwrite").parquet(args.output)

        km_model = model.stages[-1]
        centers = km_model.clusterCenters()
        center_list = [
            dict(zip(FEATURE_COLS, _vec_to_list(c))) for c in centers
        ]
        meta = {"k": args.k, "cluster_centers": center_list, "rows": clustered.count()}
        if args.centers_json:
            p = Path(args.centers_json)
            p.parent.mkdir(parents=True, exist_ok=True)
            with p.open("w", encoding="utf-8") as f:
                json.dump(meta, f, ensure_ascii=False, indent=2)
            print(f"聚类中心已写入: {args.centers_json}")
        print(f"预测结果已写入: {args.output}，{meta}")
    finally:
        spark.stop()


def _vec_to_list(v) -> list[float]:
    if hasattr(v, "toArray"):
        return [float(x) for x in v.toArray()]
    return [float(x) for x in v]


if __name__ == "__main__":
    main()
