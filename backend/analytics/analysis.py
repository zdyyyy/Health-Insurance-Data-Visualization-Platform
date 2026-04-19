"""
健康保险数据分析：优先使用 PySpark（local[*]），失败则回退到 Pandas + sklearn。
"""
from __future__ import annotations

import logging
import os
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from django.conf import settings

logger = logging.getLogger(__name__)

FEATURE_COLS = ["age", "annual_premium", "claim_amount"]
K_CLUSTERS = 3


def _data_path() -> Path:
    return Path(getattr(settings, "DATA_CSV_PATH", settings.BASE_DIR.parent / "data" / "insurance_claims.csv"))


def ensure_demo_data() -> Path:
    path = _data_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() and path.stat().st_size > 0:
        return path

    rng = np.random.default_rng(42)
    n = 600
    regions = np.array(["华东", "华北", "华南", "西南", "西北"])
    region_idx = rng.integers(0, len(regions), size=n)
    age = rng.integers(22, 66, size=n)
    smoker = rng.binomial(1, 0.22, size=n)
    annual_premium = np.clip(
        2500 + age * 80 + smoker * 4200 + rng.normal(0, 900, size=n),
        1200,
        28000,
    )
    claim_amount = np.clip(
        smoker * rng.uniform(2000, 45000, size=n)
        + (1 - smoker) * rng.uniform(0, 9000, size=n)
        + age * 120
        + rng.normal(0, 1500, size=n),
        0,
        120000,
    )

    df = pd.DataFrame(
        {
            "user_id": [f"U{i:05d}" for i in range(n)],
            "age": age,
            "annual_premium": np.round(annual_premium, 2),
            "claim_amount": np.round(claim_amount, 2),
            "region": regions[region_idx],
            "smoker": smoker,
        }
    )
    df.to_csv(path, index=False)
    return path


def load_dataframe() -> pd.DataFrame:
    path = ensure_demo_data()
    df = pd.read_csv(path)
    for c in FEATURE_COLS:
        if c not in df.columns:
            raise ValueError(f"CSV 缺少列: {c}")
    return df


def _cluster_pandas(df: pd.DataFrame) -> dict[str, Any]:
    from sklearn.cluster import KMeans

    X = df[FEATURE_COLS].values
    km = KMeans(n_clusters=K_CLUSTERS, random_state=1, n_init=10)
    labels = km.fit_predict(X)
    out = df.assign(cluster=labels)
    centers = [
        dict(zip(FEATURE_COLS, row.tolist()))
        for row in km.cluster_centers_
    ]
    dist = out["cluster"].value_counts().sort_index()
    distribution = [{"cluster": int(i), "count": int(dist[i])} for i in dist.index]
    sample = out.groupby("cluster", as_index=False).head(8)
    scatter = [
        {
            "user_id": r["user_id"],
            "age": float(r["age"]),
            "annual_premium": float(r["annual_premium"]),
            "claim_amount": float(r["claim_amount"]),
            "cluster": int(r["cluster"]),
        }
        for _, r in sample.iterrows()
    ]
    return {
        "engine": "pandas_sklearn",
        "k": K_CLUSTERS,
        "cluster_centers": centers,
        "distribution": distribution,
        "scatter_sample": scatter,
    }


def _cluster_spark(df: pd.DataFrame) -> dict[str, Any]:
    from pyspark.sql import SparkSession
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.feature import VectorAssembler

    spark = (
        SparkSession.builder.appName("HealthInsuranceAnalysis")
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    try:
        sdf = spark.createDataFrame(df)
        assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="features")
        feature_data = assembler.transform(sdf)
        kmeans = KMeans(k=K_CLUSTERS, seed=1)
        model = kmeans.fit(feature_data)
        clustered = model.transform(feature_data).toPandas()
        centers = model.clusterCenters()

        def _vec_vals(v: Any) -> list[float]:
            if hasattr(v, "toArray"):
                return [float(x) for x in v.toArray()]
            return [float(x) for x in np.asarray(v, dtype=float).ravel()]

        center_list = [dict(zip(FEATURE_COLS, _vec_vals(c))) for c in centers]
        dist = clustered["prediction"].value_counts().sort_index()
        distribution = [{"cluster": int(i), "count": int(dist[i])} for i in dist.index]
        sample = clustered.groupby("prediction", as_index=False).head(8)
        scatter = [
            {
                "user_id": r["user_id"],
                "age": float(r["age"]),
                "annual_premium": float(r["annual_premium"]),
                "claim_amount": float(r["claim_amount"]),
                "cluster": int(r["prediction"]),
            }
            for _, r in sample.iterrows()
        ]
        return {
            "engine": "pyspark",
            "k": K_CLUSTERS,
            "cluster_centers": center_list,
            "distribution": distribution,
            "scatter_sample": scatter,
        }
    finally:
        spark.stop()


def run_clustering() -> dict[str, Any]:
    df = load_dataframe()
    force_pandas = os.environ.get("USE_PANDAS_ANALYSIS", "").lower() in ("1", "true", "yes")
    use_spark = os.environ.get("USE_SPARK", "").lower() in ("1", "true", "yes")
    # Windows 上 PySpark 本地模式常因 Python worker / winutils 失败，默认走 Pandas；Linux/WSL 可设 USE_SPARK=1
    if sys.platform == "win32" and not use_spark:
        force_pandas = True
    if not force_pandas:
        try:
            return _cluster_spark(df)
        except Exception as e:
            logger.warning("PySpark 不可用或执行失败，回退 Pandas: %s", e)
    return _cluster_pandas(df)


def overview_stats() -> dict[str, Any]:
    df = load_dataframe()
    return {
        "rows": int(len(df)),
        "avg_age": float(df["age"].mean()),
        "avg_annual_premium": float(df["annual_premium"].mean()),
        "avg_claim_amount": float(df["claim_amount"].mean()),
        "smoker_ratio": float(df["smoker"].mean()),
    }


def region_stats() -> list[dict[str, Any]]:
    df = load_dataframe()
    g = df.groupby("region", as_index=False).agg(
        count=("user_id", "count"),
        avg_premium=("annual_premium", "mean"),
        avg_claim=("claim_amount", "mean"),
    )
    return g.rename(
        columns={
            "count": "policyholders",
            "avg_premium": "avg_annual_premium",
            "avg_claim": "avg_claim_amount",
        }
    ).to_dict(orient="records")


def correlation_metrics() -> dict[str, Any]:
    df = load_dataframe()
    cols = FEATURE_COLS + (["smoker"] if "smoker" in df.columns else [])
    sub = df[cols]
    corr = sub.corr()
    pairs = []
    for i, a in enumerate(cols):
        for b in cols[i + 1 :]:
            pairs.append({"a": a, "b": b, "value": float(corr.loc[a, b])})
    pairs.sort(key=lambda x: abs(x["value"]), reverse=True)
    return {
        "matrix": [[float(corr.loc[r, c]) for c in cols] for r in cols],
        "labels": cols,
        "top_pairs": pairs[:6],
    }


def premium_claim_buckets() -> list[dict[str, Any]]:
    df = load_dataframe()
    df = df.copy()
    df["premium_bucket"] = pd.cut(
        df["annual_premium"],
        bins=[0, 5000, 10000, 15000, 50000],
        labels=["0-5k", "5k-10k", "10k-15k", "15k+"],
    )
    g = (
        df.groupby("premium_bucket", observed=True)["claim_amount"]
        .mean()
        .reset_index()
        .rename(columns={"claim_amount": "avg_claim"})
    )
    return [
        {"bucket": str(r["premium_bucket"]), "avg_claim": float(r["avg_claim"])}
        for _, r in g.iterrows()
    ]
