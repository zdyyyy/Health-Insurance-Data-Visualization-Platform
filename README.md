# Health Insurance Data Visualization

A locally runnable stack for **Hadoop + Spark + Django + Vue**. Optionally use **Docker** to run **HDFS**, a small **Spark** cluster, and **Airflow** for the data pipeline.

## 1. Local only (no Docker)

- **Data**: `data/insurance_claims.csv` is created on the first API request if missing.
- **Analytics**: On Windows, **Pandas + sklearn** by default; on Linux/WSL you can set `USE_SPARK=1` to use local PySpark.
- **Backend**: `backend/` (Django REST).
- **Frontend**: `frontend/` (Vue 3 + Element Plus + ECharts).

```powershell
cd c:\Ronald\Insurance
.\.venv\Scripts\pip install -r requirements.txt
cd backend
..\.venv\Scripts\python manage.py migrate
..\.venv\Scripts\python manage.py runserver 0.0.0.0:8000
```

In a second terminal:

```powershell
cd c:\Ronald\Insurance\frontend
npm install
npm run dev
```

Open the URL Vite prints (usually `http://127.0.0.1:5173`). The dev server proxies `/api` to port `8000`.

## 2. Docker: Hadoop (HDFS) + Spark + Airflow

Install [Docker Desktop](https://www.docker.com/products/docker-desktop/) (use **Linux containers** on Windows).

```powershell
cd c:\Ronald\Insurance
docker compose up -d --build
```

The first run pulls images and builds the Airflow image; it can take several minutes. After that, prefer:

```powershell
docker compose up -d
```

unless you changed `infra/airflow/Dockerfile` or Python dependencies (then add `--build` again).

| Service        | Notes              | Default URL                    |
|----------------|--------------------|--------------------------------|
| HDFS NameNode  | Web UI             | http://127.0.0.1:9870          |
| Spark Master   | Web UI             | http://127.0.0.1:8080          |
| Airflow        | Web UI (user/pass: `admin` / `admin`) | http://127.0.0.1:8090 |

**Run the pipeline**

1. Ensure `data/insurance_claims.csv` exists on the host (e.g. start Django once so it is generated).
2. Open Airflow → unpause DAG `health_insurance_hdfs_spark` → **Trigger DAG**.
3. Task order: `upload_csv_to_hdfs` (WebHDFS upload to `hdfs://namenode:9000/user/hdfs/`) → `spark_aggregate` (PySpark reads HDFS, default `local[2]`, writes `data/spark_pipeline_output.json`).
4. Django `GET /api/pipeline/` and the frontend header show the latest Spark run summary.

**Notes**

- Spark jobs inside the Airflow container default to **`local[2]`** to avoid client-mode networking issues against `spark://` on Windows/macOS. To use the cluster, set `SPARK_MASTER=spark://spark-master:7077` in `infra/airflow.env` and verify connectivity/firewall.
- HDFS uses community images `bde2020/hadoop-*`. Spark uses **`docker.io/bitnamilegacy/spark:3.5`** because some `bitnami/spark` tags are no longer available on Docker Hub.
- If the Airflow UI on `8090` fails to load, give Docker more CPU/RAM; see `infra/airflow.env` for webserver startup tuning.

## 3. API

| Path                      | Description                                      |
|---------------------------|--------------------------------------------------|
| `GET /api/health/`        | Health check                                     |
| `GET /api/overview/`      | Sample size, means, etc.                         |
| `GET /api/clustering/`    | K-Means clustering                               |
| `GET /api/regions/`       | Stats by region                                  |
| `GET /api/correlations/`  | Correlation matrix                               |
| `GET /api/premium-buckets/` | Premium buckets vs average claim              |
| `GET /api/pipeline/`      | Airflow/Spark pipeline output and big-data UI links |

## 4. Directory layout (excerpt)

```
├── airflow/dags/           # Airflow DAGs
├── backend/                # Django
├── data/                   # Shared CSV and Spark pipeline JSON (some paths gitignored)
├── frontend/               # Vue
├── hadoop/conf/            # Hadoop: core-site, hdfs-site, mapred-site, yarn-site (mounted into Spark)
├── infra/                  # Airflow Dockerfile, hadoop.env, airflow.env
├── spark/jobs/             # PySpark: csv_to_parquet, train_cluster, train_correlation, train_gbt, etc.
└── docker-compose.yml
```
