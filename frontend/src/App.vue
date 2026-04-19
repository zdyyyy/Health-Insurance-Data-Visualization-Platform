<template>
  <el-container class="page">
    <el-header class="header">
      <div class="title">健康保险数据可视化分析</div>
      <div class="sub">
        Hadoop HDFS + Spark + Airflow 管道（Docker）与 Django API + Vue / ECharts。
        <template v-if="pipeline?.status === 'ok'">
          Spark 管道：<el-tag type="success" size="small">{{ pipeline.last_spark_run?.master }}</el-tag>
          行数 {{ pipeline.last_spark_run?.row_count }}
        </template>
        <el-tag v-else type="info" size="small" class="pipe-tag">尚未运行 Airflow DAG 或暂无输出 JSON</el-tag>
      </div>
    </el-header>
    <el-main>
      <el-row :gutter="16" class="mb">
        <el-col
          :xs="24"
          :sm="12"
          :md="8"
          :lg="i === 4 ? 4 : 5"
          v-for="(c, i) in statCards"
          :key="c.label"
        >
          <el-card shadow="hover">
            <div class="stat-label">{{ c.label }}</div>
            <div class="stat-value">{{ c.value }}</div>
          </el-card>
        </el-col>
      </el-row>

      <el-row :gutter="16" class="mb">
        <el-col :span="12">
          <el-card header="各地区平均保费与理赔">
            <div ref="regionRef" class="chart"></div>
          </el-card>
        </el-col>
        <el-col :span="12">
          <el-card header="K-Means 聚类分布（k=3）">
            <div ref="clusterRef" class="chart"></div>
          </el-card>
        </el-col>
      </el-row>

      <el-row :gutter="16" class="mb">
        <el-col :span="12">
          <el-card header="特征相关性热力图">
            <div ref="heatRef" class="chart"></div>
          </el-card>
        </el-col>
        <el-col :span="12">
          <el-card header="保费分档 vs 平均理赔">
            <div ref="bucketRef" class="chart"></div>
          </el-card>
        </el-col>
      </el-row>

      <el-row :gutter="16">
        <el-col :span="24">
          <el-card header="聚类样本散点（年龄 × 年保费，点大小=理赔额）">
            <div ref="scatterRef" class="chart tall"></div>
            <div class="engine">分析引擎：{{ engineLabel }}</div>
          </el-card>
        </el-col>
      </el-row>
    </el-main>
  </el-container>
</template>

<script setup>
import { onMounted, ref, computed } from "vue";
import axios from "axios";
import * as echarts from "echarts";

const api = axios.create({ baseURL: "/api" });

const overview = ref(null);
const regions = ref([]);
const clustering = ref(null);
const correlations = ref(null);
const buckets = ref([]);
const pipeline = ref(null);

const regionRef = ref(null);
const clusterRef = ref(null);
const heatRef = ref(null);
const bucketRef = ref(null);
const scatterRef = ref(null);

const engineLabel = computed(() => clustering.value?.engine ?? "—");

const statCards = computed(() => {
  const o = overview.value;
  if (!o) {
    return [
      { label: "样本量", value: "…" },
      { label: "平均年龄", value: "…" },
      { label: "平均年保费", value: "…" },
      { label: "平均理赔额", value: "…" },
      { label: "吸烟投保人占比", value: "…" },
    ];
  }
  return [
    { label: "样本量", value: o.rows },
    { label: "平均年龄", value: o.avg_age.toFixed(1) },
    { label: "平均年保费", value: o.avg_annual_premium.toFixed(0) },
    { label: "平均理赔额", value: o.avg_claim_amount.toFixed(0) },
    { label: "吸烟投保人占比", value: `${(o.smoker_ratio * 100).toFixed(1)}%` },
  ];
});

function mountRegion() {
  const el = regionRef.value;
  if (!el) return;
  const chart = echarts.init(el);
  const r = regions.value;
  chart.setOption({
    tooltip: { trigger: "axis" },
    legend: { data: ["平均年保费", "平均理赔额"] },
    xAxis: { type: "category", data: r.map((x) => x.region) },
    yAxis: { type: "value" },
    series: [
      { name: "平均年保费", type: "bar", data: r.map((x) => x.avg_annual_premium) },
      { name: "平均理赔额", type: "bar", data: r.map((x) => x.avg_claim_amount) },
    ],
  });
}

function mountCluster() {
  const el = clusterRef.value;
  if (!el) return;
  const chart = echarts.init(el);
  const d = clustering.value?.distribution ?? [];
  chart.setOption({
    tooltip: { trigger: "item" },
    series: [
      {
        type: "pie",
        radius: "65%",
        data: d.map((x) => ({ name: `簇 ${x.cluster}`, value: x.count })),
      },
    ],
  });
}

function mountHeat() {
  const el = heatRef.value;
  if (!el) return;
  const chart = echarts.init(el);
  const c = correlations.value;
  if (!c) return;
  const labels = c.labels;
  const data = [];
  for (let i = 0; i < labels.length; i++) {
    for (let j = 0; j < labels.length; j++) {
      data.push([j, i, c.matrix[i][j]]);
    }
  }
  chart.setOption({
    tooltip: {
      position: "top",
      formatter: (p) => `${labels[p.data[1]]} × ${labels[p.data[0]]}: ${p.data[2].toFixed(3)}`,
    },
    grid: { top: 8, bottom: 40, left: 72, right: 16 },
    xAxis: { type: "category", data: labels, splitArea: { show: true } },
    yAxis: { type: "category", data: labels, splitArea: { show: true } },
    visualMap: { min: -1, max: 1, calculable: true, orient: "horizontal", left: "center", bottom: 0 },
    series: [
      {
        type: "heatmap",
        data,
        label: { show: true, formatter: (p) => p.data[2].toFixed(2) },
      },
    ],
  });
}

function mountBuckets() {
  const el = bucketRef.value;
  if (!el) return;
  const chart = echarts.init(el);
  const b = buckets.value;
  chart.setOption({
    tooltip: { trigger: "axis" },
    xAxis: { type: "category", data: b.map((x) => x.bucket) },
    yAxis: { type: "value", name: "平均理赔" },
    series: [{ type: "line", smooth: true, data: b.map((x) => x.avg_claim), areaStyle: {} }],
  });
}

function mountScatter() {
  const el = scatterRef.value;
  if (!el) return;
  const chart = echarts.init(el);
  const pts = clustering.value?.scatter_sample ?? [];
  const clusters = [...new Set(pts.map((p) => p.cluster))].sort((a, b) => a - b);
  const palette = ["#5470c6", "#91cc75", "#fac858", "#ee6666", "#73c0de"];
  chart.setOption({
    tooltip: {
      formatter: (p) =>
        `${p.seriesName}<br/>年龄 ${p.data[0]}，年保费 ${p.data[1]}<br/>理赔 ${p.data[2]?.toFixed?.(0) ?? p.data[2]}`,
    },
    legend: { data: clusters.map((k) => `簇 ${k}`) },
    xAxis: { name: "年龄", type: "value", scale: true },
    yAxis: { name: "年保费", type: "value", scale: true },
    series: clusters.map((k, idx) => ({
      name: `簇 ${k}`,
      type: "scatter",
      symbolSize: (val) => Math.sqrt(Math.max(val[2], 1)) / 4,
      data: pts
        .filter((p) => p.cluster === k)
        .map((p) => [p.age, p.annual_premium, p.claim_amount]),
      itemStyle: { color: palette[idx % palette.length] },
    })),
  });
}

async function load() {
  const [o, r, cl, co, pb, pl] = await Promise.all([
    api.get("/overview/"),
    api.get("/regions/"),
    api.get("/clustering/"),
    api.get("/correlations/"),
    api.get("/premium-buckets/"),
    api.get("/pipeline/"),
  ]);
  overview.value = o.data;
  regions.value = r.data;
  clustering.value = cl.data;
  correlations.value = co.data;
  buckets.value = pb.data;
  pipeline.value = pl.data;

  requestAnimationFrame(() => {
    mountRegion();
    mountCluster();
    mountHeat();
    mountBuckets();
    mountScatter();
  });
}

onMounted(load);
</script>

<style scoped>
.page {
  min-height: 100vh;
  background: #f5f7fa;
}
.header {
  display: flex;
  flex-direction: column;
  justify-content: center;
  background: linear-gradient(90deg, #1d39c4, #597ef7);
  color: #fff;
}
.title {
  font-size: 22px;
  font-weight: 600;
}
.sub {
  margin-top: 6px;
  opacity: 0.9;
  font-size: 13px;
}
.pipe-tag {
  margin-left: 8px;
  vertical-align: middle;
}
.mb {
  margin-bottom: 16px;
}
.chart {
  width: 100%;
  height: 320px;
}
.chart.tall {
  height: 400px;
}
.stat-label {
  color: #909399;
  font-size: 13px;
}
.stat-value {
  margin-top: 8px;
  font-size: 24px;
  font-weight: 600;
  color: #303133;
}
.engine {
  margin-top: 8px;
  font-size: 12px;
  color: #909399;
}
</style>
