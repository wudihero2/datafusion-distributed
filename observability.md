# Observability & Metrics 完整解析

> 本文件涵蓋 `src/observability/` 和 `src/metrics/` 兩個目錄。
> 它們共同負責分散式查詢的 **指標收集、傳輸、聚合和展示**。

---

## 為什麼需要 Observability？

在分散式查詢中，一條 SQL 會被拆成多個 Stage，分散到不同的 Worker 執行。
使用者想知道：

```
❓ 每個 task 跑到哪了？完成了幾個 partition？
❓ 總共產出了多少行？
❓ 每個節點的延遲是多少？P95？P99？
❓ Worker 的 CPU 和記憶體使用率是多少？
❓ 叢集中有哪些 Worker？
```

這些就是 Observability 和 Metrics 要解決的問題。

---

## 整體架構圖

```
                    ┌────────────────────────┐
                    │      使用者/Console     │
                    │   get_task_progress()   │
                    │  get_cluster_workers()  │
                    └─────────┬──────────────┘
                              │ gRPC
                              ▼
                    ┌────────────────────────┐
                    │  ObservabilityService   │  ← 每個 Worker 上都有
                    │     (gRPC Server)       │
                    │                         │
                    │  ┌──────────────────┐   │
                    │  │  task_data_entries│   │  ← moka Cache<TaskKey, TaskData>
                    │  │  (查詢 task 進度)  │   │
                    │  └──────────────────┘   │
                    │  ┌──────────────────┐   │
                    │  │  system metrics   │   │  ← RSS, CPU (sysinfo)
                    │  │  (watch channel)  │   │
                    │  └──────────────────┘   │
                    │  ┌──────────────────┐   │
                    │  │  worker_resolver  │   │  ← 叢集 Worker 列表
                    │  └──────────────────┘   │
                    └────────────────────────┘

                              │
                    ┌─────────┴──────────┐
                    │   Metrics 系統      │
                    │                     │
    ┌───────────────┼─────────────────────┼───────────────┐
    │               │                     │               │
    ▼               ▼                     ▼               ▼
Worker 執行時     Flight metadata      Coordinator     使用者查詢
收集 metrics  →  傳回 metrics  →   聚合 metrics  →  EXPLAIN ANALYZE
                                                    顯示 metrics
```

---

## 第一部分：Observability（`src/observability/`）

### 目錄結構

```
src/observability/
├── mod.rs                  ← 模組宣告和 re-export
├── service.rs              ← ObservabilityServiceImpl（gRPC 服務）
├── gen/
│   └── src/main.rs         ← protobuf 程式碼產生器
└── generated/
    ├── mod.rs              ← 產生的模組
    └── observability.rs    ← 產生的 gRPC client/server 程式碼
```

### Protobuf 定義（generated/observability.rs）

定義了三個 RPC 和相關的 message：

| RPC | 請求 | 回應 | 用途 |
|-----|------|------|------|
| `ping` | `PingRequest`（空） | `PingResponse { value: u32 }` | 健康檢查 |
| `get_task_progress` | `GetTaskProgressRequest`（空） | `GetTaskProgressResponse` | 查詢 task 進度 |
| `get_cluster_workers` | `GetClusterWorkersRequest`（空） | `GetClusterWorkersResponse` | 取得叢集 Worker 列表 |

**核心 message 類型**：

```rust
// 單個 task 的進度
message TaskProgress {
    TaskKey task_key = 1;       // query_id + stage_id + task_number
    u64 total_partitions = 2;   // 總 partition 數
    u64 completed_partitions = 3; // 已完成的 partition 數
    TaskStatus status = 4;      // Running / Unspecified
    u64 output_rows = 5;        // 已產出的行數
}

// Worker 的系統指標
message WorkerMetrics {
    u64 rss_bytes = 1;          // 常駐記憶體（RSS）
    f64 cpu_usage_percent = 2;  // CPU 使用率（%）
}

// 查詢 task 進度的回應
message GetTaskProgressResponse {
    repeated TaskProgress tasks = 1;    // 所有 task 的進度
    WorkerMetrics worker_metrics = 2;   // 這個 Worker 的系統指標
}

// 查詢叢集 Worker 的回應
message GetClusterWorkersResponse {
    repeated string worker_urls = 1;    // 所有 Worker 的 URL
}
```

### ObservabilityServiceImpl（service.rs:22-27）

```rust
pub struct ObservabilityServiceImpl {
    // 和 Worker 共享的 task 快取（moka TTL cache）
    task_data_entries: Arc<Cache<TaskKey, Arc<SingleWriteMultiRead<ResultTaskData>>>>,

    // 用來查詢叢集中有哪些 Worker
    worker_resolver: Arc<dyn WorkerResolver + Send + Sync>,

    // 系統指標（需要 "system-metrics" feature）
    #[cfg(feature = "system-metrics")]
    system: watch::Receiver<WorkerMetrics>,
}
```

### new() 建構函式（service.rs:30-75）

```rust
pub fn new(task_data_entries, worker_resolver) -> Self {
    // 如果啟用了 system-metrics feature
    #[cfg(feature = "system-metrics")]
    {
        let (tx, rx) = tokio::sync::watch::channel(WorkerMetrics::default());
        let pid = Pid::from_u32(std::process::id());
        let mut sys = sysinfo::System::new_all();

        // 每 100ms 收集一次系統指標
        tokio::task::spawn(async move {
            loop {
                sys.refresh_process_specifics(
                    pid,
                    ProcessRefreshKind::new().with_cpu().with_memory(),
                );

                if let Some(process) = sys.process(pid) {
                    let num_cpus = std::thread::available_parallelism()
                        .map(|n| n.get() as f64)
                        .unwrap_or(1.0);
                    let metrics = WorkerMetrics {
                        rss_bytes: process.memory(),
                        // CPU 使用率正規化到 0~100%（不管幾個核心）
                        cpu_usage_percent: process.cpu_usage() as f64 / num_cpus,
                    };
                    tx.send(metrics);
                }

                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
    }
}
```

### RPC 實作

#### ping()（service.rs:80-82）

```rust
async fn ping(&self, _: Request<PingRequest>) -> Result<Response<PingResponse>, Status> {
    Ok(Response::new(PingResponse { value: 1 }))
}
```

最簡單的健康檢查。Console 會用它來測試 Worker 是否在線。

#### get_task_progress()（service.rs:84-116）

```rust
async fn get_task_progress(&self, _: Request<GetTaskProgressRequest>)
    -> Result<Response<GetTaskProgressResponse>, Status>
{
    let mut tasks = Vec::new();

    // 遍歷 moka cache 中所有的 task
    for entry in self.task_data_entries.iter() {
        let (internal_key, task_data_cell) = entry;

        // 只包含已初始化的 task（SingleWriteMultiRead.read_now()）
        if let Some(Ok(task_data)) = task_data_cell.read_now() {
            let total_partitions = task_data.total_partitions() as u64;
            let remaining = task_data.num_partitions_remaining() as u64;
            let completed_partitions = total_partitions.saturating_sub(remaining);

            // 從 plan 的 metrics 中提取 output_rows
            let output_rows = output_rows_from_plan(&task_data.plan);

            tasks.push(TaskProgress {
                task_key: Some((*internal_key).clone()),
                total_partitions,
                completed_partitions,
                status: TaskStatus::Running as i32,
                output_rows,
            });
        }
    }

    // 附上系統指標
    let worker_metrics = Some(self.collect_worker_metrics());

    Ok(Response::new(GetTaskProgressResponse { tasks, worker_metrics }))
}
```

**如何知道 task 完成了幾個 partition？**

`TaskData` 有 `num_partitions_remaining()` 方法，它追蹤還有幾個 partition 的
stream 尚未被消費完。`total_partitions - remaining = completed_partitions`。

**如何取得 output_rows？**（service.rs:146-148）

```rust
fn output_rows_from_plan(plan: &Arc<dyn ExecutionPlan>) -> u64 {
    plan.metrics().and_then(|m| m.output_rows()).unwrap_or(0) as u64
}
```

直接從 plan 的根節點讀取 DataFusion 原生的 `output_rows` metric。

#### get_cluster_workers()（service.rs:118-130）

```rust
async fn get_cluster_workers(&self, _: Request<GetClusterWorkersRequest>)
    -> Result<Response<GetClusterWorkersResponse>, Status>
{
    let urls = self.worker_resolver.get_urls()
        .map_err(|e| Status::internal(format!("Failed to resolve workers: {e}")))?;

    let worker_urls = urls.into_iter().map(|url| url.to_string()).collect();
    Ok(Response::new(GetClusterWorkersResponse { worker_urls }))
}
```

透過 `WorkerResolver` 取得所有 Worker 的 URL。Console 用它來自動發現叢集中的 Worker。

---

## 第二部分：Metrics（`src/metrics/`）

### 目錄結構

```
src/metrics/
├── mod.rs                       ← 模組宣告和 re-export
├── latency_metric.rs            ← 8 種延遲指標（Min/Max/Avg/First/P50/P75/P95/P99）
├── bytes_metric.rs              ← BytesCounterMetric（人類可讀的位元組計數）
├── task_metrics_collector.rs    ← 從 plan 樹收集 metrics
├── task_metrics_rewriter.rs     ← 把 Worker 的 metrics 寫回計畫
└── proto.rs                     ← MetricsSet ↔ protobuf 轉換
```

### mod.rs（:1-17）

```rust
// 常數：用來在 metrics 上標註 task_id
pub const DISTRIBUTED_DATAFUSION_TASK_ID_LABEL: &str = "distributed_task_id";

// 公開匯出
pub use latency_metric::{
    LatencyMetricExt,
    MinLatencyMetric, MaxLatencyMetric, AvgLatencyMetric, FirstLatencyMetric,
    P50LatencyMetric, P75LatencyMetric, P95LatencyMetric, P99LatencyMetric,
};
pub use bytes_metric::{BytesMetricExt, BytesCounterMetric};
pub use task_metrics_collector::{TaskMetricsCollector, MetricsCollectorResult};
pub use task_metrics_rewriter::{DistributedMetricsFormat, rewrite_distributed_plan_with_metrics};
```

---

### 2.1 自訂延遲指標（latency_metric.rs）

DataFusion 原生的 metrics 系統只有 `Count`、`Gauge`、`Time` 等基本類型。
本 crate 額外實作了 8 種延遲指標，都實作 `CustomMetricValue` trait。

#### LatencyMetricExt trait（:16-25）

```rust
pub trait LatencyMetricExt {
    fn min_latency(self, name: impl Into<Cow<'static, str>>) -> MinLatencyMetric;
    fn max_latency(self, name: impl Into<Cow<'static, str>>) -> MaxLatencyMetric;
    fn avg_latency(self, name: impl Into<Cow<'static, str>>) -> AvgLatencyMetric;
    fn first_latency(self, name: impl Into<Cow<'static, str>>) -> FirstLatencyMetric;
    fn p50_latency(self, name: impl Into<Cow<'static, str>>) -> P50LatencyMetric;
    fn p75_latency(self, name: impl Into<Cow<'static, str>>) -> P75LatencyMetric;
    fn p95_latency(self, name: impl Into<Cow<'static, str>>) -> P95LatencyMetric;
    fn p99_latency(self, name: impl Into<Cow<'static, str>>) -> P99LatencyMetric;
}
```

用法（在 `MetricBuilder` 上呼叫）：

```rust
let min = MetricBuilder::new(&self.metrics).min_latency("my_latency");
min.add_duration(elapsed);  // 記錄一次延遲
```

#### MinLatencyMetric（:101-170）

```rust
pub struct MinLatencyMetric {
    nanos: Arc<AtomicUsize>,  // 初始值 = usize::MAX
}
```

- `add_duration(d)`：用 `fetch_min` 原子操作記錄最小值
- `add_elapsed(start)`：從 `Instant` 計算延遲
- `aggregate(other)`：跨 partition/task 聚合時取更小的值
- `Display`：用 `human_readable_duration()` 格式化

#### MaxLatencyMetric（:172-230）

```rust
pub struct MaxLatencyMetric {
    nanos: Arc<AtomicUsize>,  // 初始值 = 0
}
```

和 MinLatencyMetric 對稱，用 `fetch_max` 記錄最大值。

#### AvgLatencyMetric（:232-303）

```rust
pub struct AvgLatencyMetric {
    nanos_sum: Arc<AtomicUsize>,   // 延遲總和
    count: Arc<AtomicUsize>,       // 計數
}
```

- `value()` = `nanos_sum / count`
- `aggregate(other)`：把兩邊的 sum 和 count 都加起來

#### FirstLatencyMetric（:305-371）

```rust
pub struct FirstLatencyMetric {
    nanos: Arc<AtomicUsize>,   // 初始值 = 0（哨兵值）
}
```

只記錄第一次的延遲，之後的 `add_duration()` 不會覆蓋。
用 `compare_exchange` 實現「只寫入一次」的語義。

#### 百分位數指標（P50/P75/P95/P99）（:373-467）

用 macro `percentile_latency_metric!` 統一生成四個結構：

```rust
macro_rules! percentile_latency_metric {
    ($name:ident, $quantile:expr) => {
        pub struct $name {
            inner: Arc<Mutex<DDSketch>>,  // Delta-Delta Sketch
        }
    }
}

percentile_latency_metric!(P50LatencyMetric, 0.50);
percentile_latency_metric!(P75LatencyMetric, 0.75);
percentile_latency_metric!(P95LatencyMetric, 0.95);
percentile_latency_metric!(P99LatencyMetric, 0.99);
```

**DDSketch** 是一個近似分位數資料結構（來自 `sketches-ddsketch` crate）：
- 記憶體使用固定，不管樣本數多少
- 相對精度保證（例如誤差不超過 1%）
- 可合併（aggregate 時 merge 兩個 sketch）

```rust
impl P50LatencyMetric {
    fn add_duration(&self, duration: Duration) {
        let nanos = duration.as_nanos().max(1) as f64;  // 最小 1 nanos，避免 0
        self.inner.lock().unwrap().add(nanos);
    }

    fn value(&self) -> usize {
        self.inner.lock().unwrap()
            .quantile(0.50)     // 取 50% 分位數
            .unwrap_or(None)
            .unwrap_or(0.0) as usize
    }

    // 聚合時合併兩個 sketch
    fn aggregate(&self, other: Arc<dyn CustomMetricValue>) {
        let other = other.as_any().downcast_ref::<Self>().unwrap();
        self.inner.lock().unwrap()
            .merge(&other.inner.lock().unwrap())
            .ok();
    }
}
```

**序列化/反序列化**：DDSketch 透過 `bincode` 序列化成 `Vec<u8>`，用於 protobuf 傳輸。

---

### 2.2 BytesCounterMetric（bytes_metric.rs）

#### BytesMetricExt trait（:16-18）

```rust
pub trait BytesMetricExt {
    fn bytes_counter(self, name: impl Into<Cow<'static, str>>) -> BytesCounterMetric;
}
```

#### BytesCounterMetric（:39-99）

```rust
pub struct BytesCounterMetric {
    bytes: Arc<AtomicUsize>,
}
```

- `add_bytes(n)`：原子加法累積位元組數
- `Display`：用 `human_readable_size()` 格式化（例如 "1.91 GB"）
- `aggregate(other)`：累加兩邊的 bytes

**為什麼不用 DataFusion 的 Count？**

因為 DataFusion 的 `Count` 在大數值時顯示為 "1.91 B"（1.91 billion），
和 "bytes" 的 "B" 容易混淆。`BytesCounterMetric` 明確顯示 KB/MB/GB。

---

### 2.3 TaskMetricsCollector — 從 Plan 樹收集 Metrics

**檔案**：`task_metrics_collector.rs`

#### 角色

在 Worker 執行完一個 task 後，需要收集這個 task 的 plan 樹中所有節點的 metrics。
`TaskMetricsCollector` 用 DataFusion 的 `TreeNodeRewriter` 模式遍歷 plan 樹。

#### 結構體（:21-27）

```rust
pub struct TaskMetricsCollector {
    task_metrics: Vec<MetricsSet>,                              // 當前 task 的 metrics
    input_task_metrics: HashMap<TaskKey, Vec<pb::MetricsSet>>,  // 子 Stage 的 metrics
}
```

#### 收集過程（f_down 方法，:40-88）

```rust
impl TreeNodeRewriter for TaskMetricsCollector {
    type Node = Arc<dyn ExecutionPlan>;

    fn f_down(&mut self, plan: Self::Node) -> Result<Transformed<Self::Node>> {
        // 1. 收集這個節點的 metrics
        match plan.metrics() {
            Some(metrics) => self.task_metrics.push(metrics.clone()),
            None => self.task_metrics.push(MetricsSet::new()),  // 空的也要佔位
        }

        // 2. 如果是 NetworkBoundary，提取它收集的子 task metrics
        let metrics_collection =
            if let Some(node) = plan.as_any().downcast_ref::<NetworkShuffleExec>() {
                Some(Arc::clone(&node.metrics_collection))
            } else if let Some(node) = plan.as_any().downcast_ref::<NetworkCoalesceExec>() {
                Some(Arc::clone(&node.metrics_collection))
            } else if let Some(node) = plan.as_any().downcast_ref::<NetworkBroadcastExec>() {
                Some(Arc::clone(&node.metrics_collection))
            } else {
                None
            };

        if let Some(metrics_collection) = metrics_collection {
            for mut entry in metrics_collection.iter_mut() {
                let task_key = entry.key().clone();
                let task_metrics = std::mem::take(entry.value_mut());  // 移走，避免複製
                // 不允許重複的 task_key（表示 bug）
                self.input_task_metrics.insert(task_key, task_metrics);
            }
            // 遇到 NetworkBoundary 就停止往下走（Jump = 跳過子樹）
            return Ok(Transformed::new(plan, false, TreeNodeRecursion::Jump));
        }

        Ok(Transformed::new(plan, false, TreeNodeRecursion::Continue))
    }
}
```

#### collect() 方法（:103-112）

```rust
pub fn collect(mut self, plan: Arc<dyn ExecutionPlan>) -> Result<MetricsCollectorResult> {
    plan.rewrite(&mut self)?;  // 用 TreeNodeRewriter 遍歷
    Ok(MetricsCollectorResult {
        task_metrics: self.task_metrics,       // 前序遍歷的 metrics 列表
        input_task_metrics: self.input_task_metrics, // 子 task 的 metrics
    })
}
```

#### 視覺化

```
假設 plan 長這樣：

ProjectionExec         ← metrics[0]
  AggregateExec(Final) ← metrics[1]
    NetworkShuffleExec  ← metrics[2] + 收集到 input_task_metrics
      RepartitionExec   ← 不會走到這裡（Jump 了）
        ...

收集結果：
  task_metrics = [ProjectionExec 的 metrics, AggregateExec 的 metrics, NetworkShuffleExec 的 metrics]
  input_task_metrics = {task_key_0: [Stage 1 的 metrics], task_key_1: [...]}
```

---

### 2.4 TaskMetricsRewriter — 把 Metrics 寫回計畫

**檔案**：`task_metrics_rewriter.rs`

#### 角色

在 Coordinator 收到所有 Worker 的 metrics 後，需要把它們「寫回」到計畫樹中，
讓使用者用 `EXPLAIN ANALYZE` 看到每個節點的 metrics。

#### DistributedMetricsFormat（:24-39）

```rust
pub enum DistributedMetricsFormat {
    Aggregated,  // 所有 task 的 metrics 聚合成一個（預設）
    PerTask,     // 每個 task 的 metrics 分開顯示（加上 task_id 後綴）
}
```

**Aggregated 範例**：`output_rows=30000`（3 個 task 各 10000 行的總和）

**PerTask 範例**：`output_rows_0=10000`, `output_rows_1=10000`, `output_rows_2=10000`

#### rewrite_distributed_plan_with_metrics()（:43-89）

```rust
pub fn rewrite_distributed_plan_with_metrics(
    plan: Arc<dyn ExecutionPlan>,
    format: DistributedMetricsFormat,
) -> Result<Arc<dyn ExecutionPlan>> {
    // 1. 確認根節點是 DistributedExec
    let distributed_exec = plan.as_any().downcast_ref::<DistributedExec>()?;

    // 2. 從 prepared_plan 收集 metrics
    let MetricsCollectorResult { task_metrics, input_task_metrics } =
        TaskMetricsCollector::new().collect(distributed_exec.prepared_plan()?)?;

    // 3. 用 metrics 改寫 DistributedExec 的子計畫
    let dist_exec_plan_with_metrics = rewrite_local_plan_with_metrics(
        format.to_rewrite_ctx(0),  // Coordinator 是 task 0
        plan.children()[0].clone(),
        task_metrics,
    )?;
    let plan = plan.with_new_children(vec![dist_exec_plan_with_metrics])?;

    // 4. 遍歷每個 NetworkBoundary，用 stage_metrics_rewriter 改寫其子 Stage
    let transformed = plan.transform_down(|plan| {
        if let Some(network_boundary) = plan.as_network_boundary() {
            let stage = network_boundary.input_stage();
            let plan_with_metrics = stage_metrics_rewriter(stage, metrics_collection, format)?;

            // 用 MetricsWrapperExec 包裝 NetworkBoundary，注入 metrics
            let wrapped = MetricsWrapperExec::new(
                network_boundary.with_input_stage(Stage::new(
                    stage.query_id, stage.num, plan_with_metrics, stage.tasks.len(),
                ))?,
                plan.metrics().unwrap_or_default(),
            );
            return Ok(Transformed::yes(Arc::new(wrapped)));
        }
        Ok(Transformed::no(plan))
    })?;

    Ok(transformed.data)
}
```

#### rewrite_local_plan_with_metrics()（:151-178）

把一個 task 的 metrics 寫回本地 plan 樹：

```rust
fn rewrite_local_plan_with_metrics(
    ctx: RewriteCtx,
    plan: Arc<dyn ExecutionPlan>,
    metrics: Vec<MetricsSet>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut metric_index = 0;
    let transformed = plan.transform_down(|node| {
        // 在 NetworkBoundary 停止（那是另一個 Stage 的事）
        if node.as_network_boundary().is_some() {
            return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
        }

        // 取出這個節點對應的 metrics
        let metrics_set = metrics[metric_index].clone();
        metric_index += 1;

        // 如果是 PerTask 模式，加上 task_id label
        let metrics_set = ctx.maybe_rewrite_node_metics(metrics_set);

        // 用 MetricsWrapperExec 包裝
        Ok(Transformed::yes(Arc::new(MetricsWrapperExec::new(node, metrics_set))))
    })?;
    Ok(transformed.data)
}
```

#### stage_metrics_rewriter()（:204-269）

把一個 Stage 的所有 task 的 metrics 聚合後寫回 plan 樹：

```rust
fn stage_metrics_rewriter(
    stage: &Stage,
    input_task_metrics: Arc<HashMap<TaskKey, Vec<pb::MetricsSet>>>,
    format: DistributedMetricsFormat,
) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = stage.plan.as_ref().unwrap();

    // 找出屬於這個 Stage 的所有 task metrics
    let task_keys: Vec<TaskKey> = (0..stage.tasks.len())
        .map(|i| TaskKey {
            query_id: stage.query_id.as_bytes().to_vec(),
            stage_id: stage.num as _,
            task_number: i as _,
        })
        .collect();

    // 對每個 task 的 metrics 做處理
    for (i, task_key) in task_keys.iter().enumerate() {
        if let Some(proto_metrics) = input_task_metrics.get(task_key) {
            // 把 protobuf metrics 轉回 DataFusion MetricsSet
            let task_metrics: Vec<MetricsSet> = proto_metrics.iter()
                .map(|m| metrics_set_proto_to_df(m))
                .collect()?;

            // 用 rewrite_local_plan_with_metrics 處理這個 task 的 plan
            let rewrite_ctx = format.to_rewrite_ctx(i as u64);
            plan = rewrite_local_plan_with_metrics(rewrite_ctx, plan, task_metrics)?;
        }
    }

    Ok(plan)
}
```

#### annotate_metrics_set_with_task_id()（:119-136）

在 PerTask 模式下，為每個 metric 加上 task_id label：

```rust
fn annotate_metrics_set_with_task_id(metrics_set: MetricsSet, task_id: u64) -> MetricsSet {
    let mut new_set = MetricsSet::new();
    for metric in metrics_set.iter() {
        // 複製原有 labels 並加上 task_id
        let mut labels = metric.labels().to_vec();
        labels.push(Label::new(DISTRIBUTED_DATAFUSION_TASK_ID_LABEL, task_id.to_string()));
        // 建立新的 Metric（新的 labels）
        new_set.push(Arc::new(Metric::new_with_labels(
            metric.value().clone(),
            metric.partition(),
            labels,
        )));
    }
    new_set
}
```

---

### 2.5 Proto 轉換（proto.rs）

#### 角色

`MetricsSet` 需要在 Worker 和 Coordinator 之間透過 gRPC（protobuf）傳輸。
`proto.rs` 負責雙向轉換。

#### df_metrics_set_to_proto()（:21-44）

```rust
pub fn df_metrics_set_to_proto(metrics_set: &MetricsSet) -> Result<pb::MetricsSet> {
    let mut metrics = Vec::new();
    for metric in metrics_set.iter() {
        match df_metric_to_proto(metric.clone()) {
            Ok(m) => metrics.push(m),
            Err(e) if e.message().contains(CUSTOM_METRICS_NOT_SUPPORTED)
                   || e.message().contains(UNSUPPORTED_METRICS) => {
                // 忽略不支援的自訂 metrics（優雅降級）
            }
            Err(e) => return Err(e),
        }
    }
    Ok(pb::MetricsSet { metrics })
}
```

#### 支援的 MetricValue 類型（df_metric_to_proto :67-275）

| DataFusion MetricValue | Protobuf Value | 說明 |
|----------------------|----------------|------|
| `OutputRows` | `OutputRows(u64)` | 輸出行數 |
| `ElapsedCompute` | `ElapsedCompute(u64)` | 計算時間（nanos） |
| `SpillCount` | `SpillCount(u64)` | spill 次數 |
| `SpilledBytes` | `SpilledBytes(u64)` | spill 位元組數 |
| `SpilledRows` | `SpilledRows(u64)` | spill 行數 |
| `CurrentMemoryUsage` | `CurrentMemoryUsage(u64)` | 記憶體使用 |
| `Count { name }` | `Count { name, value }` | 具名計數 |
| `Gauge { name }` | `Gauge { name, value }` | 具名量表 |
| `Time { name }` | `Time { name, value }` | 具名時間 |
| `StartTimestamp` | `StartTimestamp { nanos }` | 開始時間戳 |
| `EndTimestamp` | `EndTimestamp { nanos }` | 結束時間戳 |
| `OutputBytes` | `OutputBytes(u64)` | 輸出位元組 |
| `OutputBatches` | `OutputBatches(u64)` | 輸出 batch 數 |
| `PruningMetrics` | `PruningMetrics { name, pruned, matched }` | 剪枝指標 |
| `Ratio` | `Ratio { name, part, total }` | 比率指標 |

#### 自訂 Custom Metrics 的轉換（:159-244）

```rust
// 將 Custom metrics 轉換為 protobuf
MetricValue::Custom { name, value } => {
    if let Some(v) = value.as_any().downcast_ref::<MinLatencyMetric>() {
        Ok(pb::Metric { value: Some(CustomMinLatency { name, value: v.value() }) })
    } else if let Some(v) = value.as_any().downcast_ref::<MaxLatencyMetric>() {
        Ok(pb::Metric { value: Some(CustomMaxLatency { name, value: v.value() }) })
    } else if let Some(v) = value.as_any().downcast_ref::<AvgLatencyMetric>() {
        Ok(pb::Metric { value: Some(CustomAvgLatency { name, nanos_sum: v.nanos_sum(), count: v.count() }) })
    } else if let Some(v) = value.as_any().downcast_ref::<FirstLatencyMetric>() {
        Ok(pb::Metric { value: Some(CustomFirstLatency { name, value: v.value() }) })
    } else if let Some(v) = value.as_any().downcast_ref::<BytesCounterMetric>() {
        Ok(pb::Metric { value: Some(CustomBytesCount { name, value: v.value() }) })
    } else if let Some(v) = value.as_any().downcast_ref::<P50LatencyMetric>() {
        // 百分位數用 bincode 序列化 DDSketch
        Ok(pb::Metric { value: Some(CustomP50Latency { sketch_bytes: v.serialize_sketch() }) })
    }
    // ... P75, P95, P99 同理
}
```

#### metrics_set_proto_to_df()（:47-57）

反向轉換：protobuf → DataFusion MetricsSet。
每種 protobuf value 對應建立正確的 DataFusion Metric 實例。

百分位數指標的反序列化（:278-559）：

```rust
CustomP50Latency { sketch_bytes, .. } => {
    let sketch: DDSketch = bincode::deserialize(&sketch_bytes)?;
    MetricValue::Custom {
        name,
        value: Arc::new(P50LatencyMetric::from_sketch(sketch)),
    }
}
```

---

## 完整 Metrics 流程

把所有組件串在一起，一條分散式查詢的 metrics 流程是：

```
1. Worker 執行 task
   │
   ├─ 每個 ExecutionPlan 節點在 execute() 時記錄 metrics
   │   （output_rows, elapsed_compute, 自訂延遲指標等）
   │
   └─ task 完成後，Worker 在 Flight 回應的 metadata 中附上 metrics
      └─ impl_execute_task.rs:build_flight_data_stream()
         └─ TaskMetricsCollector::new().collect(plan)
            └─ df_metrics_set_to_proto() 轉成 protobuf
               └─ 放入 FlightAppMetadata::MetricsCollection

2. Coordinator 的 Network 節點收到 metrics
   │
   └─ NetworkShuffleExec / NetworkCoalesceExec / NetworkBroadcastExec
      └─ stream_partition() 的 callback 解析 metadata
         └─ metrics_collection.insert(task_key, task_metrics)

3. 使用者查詢 EXPLAIN ANALYZE
   │
   └─ rewrite_distributed_plan_with_metrics()
      ├─ TaskMetricsCollector 從 prepared_plan 收集所有 metrics
      ├─ stage_metrics_rewriter 把每個 Stage 的 task metrics 寫回
      │   └─ metrics_set_proto_to_df() 轉回 DataFusion MetricsSet
      │   └─ MetricsWrapperExec 注入 metrics 到每個節點
      └─ 最終的 plan 樹每個節點都有完整的 metrics

4. 使用者查詢 task 進度（console）
   │
   └─ ObservabilityServiceImpl::get_task_progress()
      └─ 遍歷 task_data_entries cache
         └─ 回傳 TaskProgress（進度 + output_rows）
            + WorkerMetrics（RSS + CPU）
```

---

## 源碼位置速查

### Observability

| 概念 | 檔案 | 行號 |
|------|------|------|
| ObservabilityServiceImpl struct | `observability/service.rs` | `:22-27` |
| new() 建構函式 | `observability/service.rs` | `:30-75` |
| 系統指標收集（system-metrics） | `observability/service.rs` | `:43-67` |
| ping() RPC | `observability/service.rs` | `:80-82` |
| get_task_progress() RPC | `observability/service.rs` | `:84-116` |
| get_cluster_workers() RPC | `observability/service.rs` | `:118-130` |
| output_rows_from_plan() | `observability/service.rs` | `:146-148` |

### Metrics

| 概念 | 檔案 | 行號 |
|------|------|------|
| LatencyMetricExt trait | `metrics/latency_metric.rs` | `:16-25` |
| MinLatencyMetric | `metrics/latency_metric.rs` | `:101-170` |
| MaxLatencyMetric | `metrics/latency_metric.rs` | `:172-230` |
| AvgLatencyMetric | `metrics/latency_metric.rs` | `:232-303` |
| FirstLatencyMetric | `metrics/latency_metric.rs` | `:305-371` |
| percentile_latency_metric! macro | `metrics/latency_metric.rs` | `:373-467` |
| BytesMetricExt trait | `metrics/bytes_metric.rs` | `:16-18` |
| BytesCounterMetric struct | `metrics/bytes_metric.rs` | `:39-99` |
| TaskMetricsCollector struct | `metrics/task_metrics_collector.rs` | `:21-27` |
| TreeNodeRewriter f_down() | `metrics/task_metrics_collector.rs` | `:40-88` |
| collect() | `metrics/task_metrics_collector.rs` | `:103-112` |
| DistributedMetricsFormat enum | `metrics/task_metrics_rewriter.rs` | `:24-39` |
| rewrite_distributed_plan_with_metrics() | `metrics/task_metrics_rewriter.rs` | `:43-89` |
| rewrite_local_plan_with_metrics() | `metrics/task_metrics_rewriter.rs` | `:151-178` |
| stage_metrics_rewriter() | `metrics/task_metrics_rewriter.rs` | `:204-269` |
| annotate_metrics_set_with_task_id() | `metrics/task_metrics_rewriter.rs` | `:119-136` |
| df_metrics_set_to_proto() | `metrics/proto.rs` | `:21-44` |
| df_metric_to_proto() | `metrics/proto.rs` | `:67-275` |
| metrics_set_proto_to_df() | `metrics/proto.rs` | `:47-57` |
| metric_proto_to_df() | `metrics/proto.rs` | `:278-559` |
| MetricsWrapperExec struct | `execution_plans/metrics.rs` | `:14-18` |
| DISTRIBUTED_DATAFUSION_TASK_ID_LABEL | `metrics/mod.rs` | `:16` |
