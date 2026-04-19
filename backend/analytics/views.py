import json
from pathlib import Path

from django.conf import settings
from rest_framework.decorators import api_view
from rest_framework.response import Response

from . import analysis


def _bigdata_ui_links():
    return {
        "hdfs_namenode": "http://127.0.0.1:9870",
        "spark_master": "http://127.0.0.1:8080",
        "airflow": "http://127.0.0.1:8090",
    }


@api_view(["GET"])
def health(_request):
    return Response({"ok": True, "service": "health-insurance-analytics"})


@api_view(["GET"])
def overview(_request):
    return Response(analysis.overview_stats())


@api_view(["GET"])
def clustering(_request):
    return Response(analysis.run_clustering())


@api_view(["GET"])
def regions(_request):
    return Response(analysis.region_stats())


@api_view(["GET"])
def correlations(_request):
    return Response(analysis.correlation_metrics())


@api_view(["GET"])
def premium_buckets(_request):
    return Response(analysis.premium_claim_buckets())


@api_view(["GET"])
def pipeline(_request):
    path = getattr(settings, "PIPELINE_OUTPUT_JSON", None)
    if not path or not Path(path).is_file():
        return Response(
            {
                "status": "pending",
                "message": "尚无 Spark 管道输出。请将 insurance_claims.csv 放在 ./data 后，在 Airflow 中运行 DAG health_insurance_hdfs_spark。",
                "uis": _bigdata_ui_links(),
            }
        )
    with Path(path).open(encoding="utf-8") as f:
        last_run = json.load(f)
    return Response(
        {
            "status": "ok",
            "uis": _bigdata_ui_links(),
            "last_spark_run": last_run,
        }
    )
