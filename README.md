# 健康保险数据可视化分析

对应「Hadoop + Spark + Django + Vue」的本地可运行版本，并可选通过 **Docker** 拉起 **HDFS + Spark 集群 + Airflow** 编排管道。

## 一、仅本机（无 Docker）

- **数据**：`data/insurance_claims.csv` 首次请求 API 时自动生成。
- **分析**：Windows 上默认 **Pandas + sklearn**；Linux/WSL 可设 `USE_SPARK=1` 使用本地 PySpark。
- **后端**：`backend/`（Django REST）
- **前端**：`frontend/`（Vue 3 + Element Plus + ECharts）

```powershell
cd c:\Ronald\Insurance
.\.venv\Scripts\pip install -r requirements.txt
cd backend
..\ .\.venv\Scripts\python manage.py migrate
..\ .\.venv\Scripts\python manage.py runserver 0.0.0.0:8000
```

另开终端：

```powershell
cd c:\Ronald\Insurance\frontend
npm install
npm run dev
```

浏览器访问 Vite 提示的地址（一般为 `http://127.0.0.1:5173`），`/api` 会代理到 `8000`。

## 二、Docker：Hadoop（HDFS）+ Spark + Airflow

需安装 [Docker Desktop](https://www.docker.com/products/docker-desktop/)（Windows 使用 Linux 容器）。

```powershell
cd c:\Ronald\Insurance
docker compose up -d --build
```

| 服务 | 说明 | 默认地址 |
|------|------|----------|
| HDFS NameNode | Web UI | http://127.0.0.1:9870 |
| Spark Master | Web UI | http://127.0.0.1:8080 |
| Airflow | Web UI（用户/密码：`admin` / `admin`） | http://127.0.0.1:8090 |

**跑通管道：**

1. 在宿主机准备 `data/insurance_claims.csv`（可先启动 Django 一次自动生成）。
2. 打开 Airflow → 启用 DAG `health_insurance_hdfs_spark` → **Trigger DAG**。
3. 任务顺序：`upload_csv_to_hdfs`（WebHDFS 上传到 `hdfs://namenode:9000/user/hdfs/`）→ `spark_aggregate`（PySpark 读 HDFS，默认 `local[2]`，结果写入 `data/spark_pipeline_output.json`）。
4. Django `GET /api/pipeline/` 与前端页眉会显示最近一次 Spark 运行摘要。

**说明：**

- Spark 作业在 Airflow 容器内默认使用 **`local[2]`**，避免 Windows/macOS 下 client 模式连 `spark://` 的驱动网络问题；需要时可改 `infra/airflow.env` 中的 `SPARK_MASTER=spark://spark-master:7077`（需自行验证集群与防火墙）。
- HDFS 镜像使用社区镜像 `bde2020/hadoop-*`；若拉取失败，可改用自建 Hadoop 或仅保留 Airflow+Spark 部分并自行挂载配置。

## 三、API

| 路径 | 说明 |
|------|------|
| `GET /api/health/` | 健康检查 |
| `GET /api/overview/` | 样本量、均值等 |
| `GET /api/clustering/` | K-Means 聚类 |
| `GET /api/regions/` | 分地区统计 |
| `GET /api/correlations/` | 相关性矩阵 |
| `GET /api/premium-buckets/` | 保费分档 vs 平均理赔 |
| `GET /api/pipeline/` | Airflow/Spark 管道输出与大数据组件 UI 链接 |

## 四、目录结构（节选）

```
├── airflow/dags/           # Airflow DAG
├── backend/                # Django
├── data/                   # 共享 CSV 与 Spark 管道 JSON（gitignore 部分文件）
├── frontend/               # Vue
├── hadoop/conf/            # Hadoop：core-site、hdfs-site、mapred-site、yarn-site（Spark 容器挂载）
├── infra/                  # Airflow Dockerfile、hadoop.env、airflow.env
├── spark/jobs/             # PySpark：csv_to_parquet、train_cluster、train_correlation、train_gbt 等
└── docker-compose.yml
```
