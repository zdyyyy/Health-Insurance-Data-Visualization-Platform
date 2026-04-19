"""
梯度提升树回归（GBTRegressor）：用 age, annual_premium, smoker 预测 claim_amount。
输出测试集 RMSE，并可选保存模型到路径。
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import SparkSession


FEATURE_COLS = ["age", "annual_premium", "smoker"]
LABEL_COL = "claim_amount"


def main() -> None:
    parser = argparse.ArgumentParser(description="GBT 回归训练（预测理赔额）")
    parser.add_argument("--input", required=True, help="Parquet 或 CSV 路径")
    parser.add_argument(
        "--model-out",
        default="",
        help="可选：保存 PipelineModel 的目录",
    )
    parser.add_argument(
        "--metrics-json",
        default="",
        help="可选：RMSE 等指标写入 JSON",
    )
    parser.add_argument("--max-iter", type=int, default=15)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--master",
        default=os.environ.get("SPARK_MASTER", "local[*]"),
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("train_gbt_regressor")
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

        for c in FEATURE_COLS + [LABEL_COL]:
            if c not in df.columns:
                raise ValueError(f"缺少列: {c}")

        train_df, test_df = df.randomSplit([0.8, 0.2], seed=args.seed)

        assembler = VectorAssembler(
            inputCols=FEATURE_COLS, outputCol="features", handleInvalid="skip"
        )
        gbt = GBTRegressor(
            featuresCol="features",
            labelCol=LABEL_COL,
            predictionCol="prediction",
            maxIter=args.max_iter,
            seed=args.seed,
        )
        pipeline = Pipeline(stages=[assembler, gbt])
        model = pipeline.fit(train_df)
        predictions = model.transform(test_df)

        evaluator = RegressionEvaluator(
            labelCol=LABEL_COL,
            predictionCol="prediction",
            metricName="rmse",
        )
        rmse = evaluator.evaluate(predictions)
        r2 = RegressionEvaluator(
            labelCol=LABEL_COL,
            predictionCol="prediction",
            metricName="r2",
        ).evaluate(predictions)

        metrics = {
            "rmse": float(rmse),
            "r2": float(r2),
            "train_rows": train_df.count(),
            "test_rows": test_df.count(),
            "label": LABEL_COL,
            "features": FEATURE_COLS,
        }
        print(metrics)

        if args.model_out:
            out = Path(args.model_out)
            out.parent.mkdir(parents=True, exist_ok=True)
            model.write().overwrite().save(str(out))
            print(f"模型已保存: {args.model_out}")

        if args.metrics_json:
            p = Path(args.metrics_json)
            p.parent.mkdir(parents=True, exist_ok=True)
            with p.open("w", encoding="utf-8") as f:
                json.dump(metrics, f, ensure_ascii=False, indent=2)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
