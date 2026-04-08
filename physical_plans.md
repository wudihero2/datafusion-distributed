# 所有自訂 Physical Plan（ExecutionPlan）完整解析

> 本 crate 在 DataFusion 原生的 `ExecutionPlan` 之上新增了 **8 個** 自訂節點。
> 本文件用「把你當剛接觸分散式系統的新手」的方式，逐一解釋每個節點的用途、原理和源碼。

---

## 先搞清楚：什麼是 ExecutionPlan？

在 DataFusion 中，一條 SQL 最終會變成一棵 **ExecutionPlan 樹**。每個節點都實作 `ExecutionPlan` trait：

```rust
trait ExecutionPlan {
    fn execute(&self, partition: usize, context: Arc<TaskContext>)
        -> Result<SendableRecordBatchStream>;
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>>;
    fn properties(&self) -> &PlanProperties;   // 告訴上層「我有幾個 partition」
    fn metrics(&self) -> Option<MetricsSet>;   // 回傳執行指標
    // ...
}
```

**核心概念**：
- `partition`：一個 partition 就是一個獨立的資料流。多個 partition 可以平行執行。
- `execute(partition)` 回傳一個 `Stream<RecordBatch>`，上層節點 poll 它拿資料。
- 整棵樹是 **pull-based**：上層節點「拉」下層的資料。

---

## 總覽：8 個自訂節點

所有檔案在 `src/execution_plans/` 目錄下，`mod.rs`（:1-22）列出了所有模組：

```
DistributedExec                     ← 最頂層，協調整個分散式查詢
  └─ ... 原生節點 ...
       └─ NetworkCoalesceExec       ← 收攏多個 Worker 的結果
            └─ ... 原生節點 ...
                 └─ NetworkShuffleExec   ← 跨 Worker 重分區
                      └─ ... 原生節點 ...
                           └─ NetworkBroadcastExec  ← 跨 Worker 廣播小表
                                └─ BroadcastExec           ← 本地快取 + 複製
                                     └─ PartitionIsolatorExec  ← 每個 task 只處理自己的 partition
                                          └─ DataSourceExec    ← 原生的資料來源

ChildrenIsolatorUnionExec           ← 特殊的 Union，讓不同 task 跑不同子計畫

MetricsWrapperExec                  ← 透明包裝，為節點附加自訂 metrics
```

### 輔助模組

- **`common.rs`**（:1-26）：提供 `scale_partitioning()` 和 `scale_partitioning_props()` 工具函式，
  用來等比放大 partition 數（例如把 Hash(4) 變成 Hash(8)）。
  NetworkShuffleExec 和 NetworkCoalesceExec 都用到它。

---

## 1. DistributedExec — 分散式查詢的入口

**檔案**：`src/execution_plans/distributed.rs`

### 它是什麼？

整棵分散式計畫的 **最外層包裝**。使用者呼叫 `df.execute_stream()` 時，
最終進到 `DistributedExec::execute()`。

### 結構體（:50-54）

```rust
pub struct DistributedExec {
    pub plan: Arc<dyn ExecutionPlan>,                          // 內部的分散式計畫
    pub prepared_plan: Arc<Mutex<Option<Arc<dyn ExecutionPlan>>>>, // 準備好的計畫（延遲產生）
    metrics: ExecutionPlanMetricsSet,                          // 指標
}
```

還有一個內部結構 `PreparedPlan`（:56-59）：

```rust
struct PreparedPlan {
    plan: Arc<dyn ExecutionPlan>,    // 已分配 Worker URL 的計畫
    join_set: JoinSet<Result<()>>,   // 送 SetPlan 的非同步任務集合
}
```

### execute() 做什麼？（:209-252）

**限制**：只有 1 個 partition（`partition == 0`）。因為最終結果只能有一份。
如果 `partition > 0`，直接回傳錯誤（:214-222）。

```
execute(partition=0)
      │
      ├─ prepare_plan()（:89-172）
      │   ├─ 從 WorkerResolver 拿到所有 Worker URL（:90-93）
      │   ├─ 建立 DistributedCodec 用於序列化（:91）
      │   ├─ 建立 plan_bytes_sent 和 plan_send_latency 指標（:96-106）
      │   ├─ transform_up 遍歷計畫樹（:109-167）
      │   │   ├─ 只處理 NetworkBoundary 節點（:111-113）
      │   │   ├─ 把子計畫序列化成 protobuf bytes（:126-127）
      │   │   ├─ 隨機選起始 URL，依序分配 Worker（:121, :134）
      │   │   ├─ 為每個 task spawn async 送 SetPlan（:152-156）
      │   │   └─ 把 input_stage.plan 設為 None（:161-166）
      │   │       → 網路邊界變成無子節點，不再往下遍歷
      │   └─ 回傳 PreparedPlan { plan, join_set }
      │
      └─ 同時啟動兩個並行任務：（:232-251）
          ├─ 任務 1（:235-243）：plan.execute() — 開始拉資料
          │   └─ 透過 RecordBatchReceiverStreamBuilder 的 tx channel 送出
          └─ 任務 2（:245-250）：等所有 SetPlan 送完
              └─ join_set.join_all().await
```

### send_plan_task()（:259-280）

每個 Worker 的 SetPlan 請求由這個函式處理：

```rust
async fn send_plan_task(ctx: Arc<TaskContext>, url: Url, request: SetPlanRequest) -> Result<()> {
    let channel_resolver = get_distributed_channel_resolver(ctx.as_ref());
    let mut client = channel_resolver.get_worker_client_for_url(&url).await?;
    // 加上 config extension 和 passthrough headers
    let msg = CoordinatorToWorkerMsg { inner: Some(Inner::SetPlanRequest(request)) };
    client.coordinator_channel(request).await?;
}
```

### 為什麼 execute 和 SetPlan 是並行？

SetPlan 送出的同時就開始執行計畫。Worker 那邊如果 plan 還沒到，
`impl_execute_task` 會等最多 10 秒。這樣可以 **pipeline 化**，不用等全部 Worker 都準備好。

### 內部的 LatencyMetric 結構（:284-335）

DistributedExec 用一個自訂的 `LatencyMetric` 記錄 SetPlan 的延遲統計：

```rust
struct LatencyMetric {
    max: Time,                     // DataFusion 的 Time 指標
    avg: Time,
    max_latency_micros: AtomicU64, // 原子操作記錄最大值
    sum_latency_micros: AtomicU64, // 累計總和
    count_latency_micros: AtomicU64, // 計數
}
```

在 `Drop` 時才把原子值轉換成 DataFusion 的 `Time` 指標（:292-302），
這是為了避免 DataFusion API 的限制。`record()` 方法（:329-334）用 `Instant::elapsed()` 記錄延遲。

### EXPLAIN 中的顯示

```
DistributedExec
```

---

## 2. NetworkShuffleExec — 跨 Worker 資料重分區

**檔案**：`src/execution_plans/network_shuffle.rs`

### 它是什麼？

類似 Spark 的 `ShuffleExchange`。把資料按照 Hash Key **重新分配到不同 Worker**。
是 `RepartitionExec` 的分散式版本。

### 為什麼需要它？

`GROUP BY "RainToday"` 這種查詢，需要讓所有 `RainToday = 'yes'` 的資料
到同一個 Worker 做最終聚合。原本資料分散在各 Worker 上，需要 shuffle。

### 視覺化

源碼中有詳細的 ASCII 圖（:36-94），以下是簡化版：

```
Stage 1 (3 tasks)                    Stage 2 (2 tasks)
┌──────────┐                         ┌──────────┐
│ Worker-A │ ──── partition 1,4 ────→│ Worker-X │ (task 0)
│  (task 0)│ ──── partition 2,5 ────→│ Worker-Y │ (task 1)
├──────────┤                         ├──────────┤
│ Worker-B │ ──── partition 1,4 ────→│ Worker-X │
│  (task 1)│ ──── partition 2,5 ────→│ Worker-Y │
├──────────┤                         ├──────────┤
│ Worker-C │ ──── partition 1,4 ────→│ Worker-X │
│  (task 2)│ ──── partition 2,5 ────→│ Worker-Y │
└──────────┘                         └──────────┘

重點：每個 Stage 2 的 task 從 Stage 1 的「所有」task 拉取屬於自己的 partition。
```

### 結構體（:107-121）

```rust
pub struct NetworkShuffleExec {
    properties: PlanProperties,       // 對外宣告的 partition 數（= 原始 partition 數）
    input_stage: Stage,               // 上游 Stage（含子計畫 + task 列表）
    worker_connections: WorkerConnectionPool,  // 連線池（每個 input task 一條 gRPC stream）
    metrics_collection: Arc<DashMap<TaskKey, Vec<pb::MetricsSet>>>,  // 收集上游 metrics
}
```

### try_new() 的關鍵操作（:128-171）

**要求**：input 必須是 Hash 分區（:135-137），否則回傳錯誤。

**核心邏輯**：它會 **放大 RepartitionExec 的 partition 數**（:139-158）：

```rust
let transformed = input.transform_down(|plan| {
    if let Some(r_exe) = plan.as_any().downcast_ref::<RepartitionExec>() {
        // 找到 RepartitionExec，放大 partition 數
        let scaled = RepartitionExec::try_new(
            r_exe.children()[0],
            scale_partitioning(r_exe.partitioning(), |p| p * task_count),
            //                                        ^^^^^^^^^^^^^^^^^^^
            // 原本 Hash(4)，乘以 task_count=2，變成 Hash(8)
        )?;
        Ok(Transformed::new(scaled, true, TreeNodeRecursion::Stop))
    } else if matches!(plan.output_partitioning(), Partitioning::Hash(_, _)) {
        // 可能是 CoalesceBatchesExec 等透傳節點，保留
        Ok(Transformed::no(plan))
    } else {
        plan_err!("input must be hash partitioned")
    }
})?;
```

**為什麼要放大？**

```
原始：RepartitionExec(Hash, 4 partitions)
      partition 0, 1, 2, 3

放大：RepartitionExec(Hash, 4 * 2 = 8 partitions)
      partition 0, 1, 2, 3, 4, 5, 6, 7

task 0 拉 partition 0~3（offset = 0 * 4 = 0）
task 1 拉 partition 4~7（offset = 1 * 4 = 4）

每個 task 拿到不重疊的一組 partition！
```

### execute() 邏輯（:227-261）

```rust
fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<Stream> {
    let task_context = DistributedTaskContext::from_ctx(&context);

    // 計算這個 task 的 partition offset
    // task 0: off = 0, task 1: off = 4
    let off = self.properties.partitioning.partition_count() * task_context.task_index;

    let mut streams = Vec::with_capacity(self.input_stage.tasks.len());

    // 對每個 input task 建立連線，拉取 off+partition 這個 partition
    for input_task_index in 0..self.input_stage.tasks.len() {
        let worker_connection = self.worker_connections.get_or_init_worker_connection(
            &self.input_stage,
            off..(off + self.properties.partitioning.partition_count()),
            input_task_index,
            &context,
        )?;

        // stream_partition 拉取特定 partition 的資料
        // 同時收集 metrics（Flight metadata 帶回）
        let stream = worker_connection.stream_partition(off + partition, |meta| {
            if let Some(flight_app_metadata::Content::MetricsCollection(m)) = meta.content {
                for task_metrics in m.tasks {
                    if let Some(task_key) = task_metrics.task_key {
                        metrics_collection.insert(task_key, task_metrics.metrics);
                    }
                }
            }
        })?;
        streams.push(stream);
    }

    // 合併來自所有 input task 的串流（用 select_all，哪個先有資料就先拿）
    Ok(RecordBatchStreamAdapter::new(self.schema(), futures::stream::select_all(streams)))
}
```

### NetworkBoundary trait 實作（:174-184）

```rust
impl NetworkBoundary for NetworkShuffleExec {
    fn input_stage(&self) -> &Stage { &self.input_stage }
    fn with_input_stage(&self, input_stage: Stage) -> Result<Arc<dyn ExecutionPlan>> {
        let mut self_clone = self.clone();
        self_clone.input_stage = input_stage;
        Ok(Arc::new(self_clone))
    }
}
```

`NetworkBoundary` 是所有跨網路節點共用的 trait，讓 `DistributedExec::prepare_plan()` 可以統一處理。

### EXPLAIN 中的顯示

```
[Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=3
```

---

## 3. NetworkBroadcastExec — 跨 Worker 廣播

**檔案**：`src/execution_plans/network_broadcast.rs`

### 它是什麼？

用於 Broadcast Hash Join。把 **小表** 的資料廣播到每個消費者 task，
讓每個 Worker 都有完整的小表，可以和本地的大表做 Join。

### 和 NetworkShuffleExec 的區別

| | NetworkShuffleExec | NetworkBroadcastExec |
|---|---|---|
| 資料分配 | 按 Hash Key 分配，每個 consumer 拿不同的資料 | 每個 consumer 拿 **完整** 的資料 |
| 拉取方式 | 每個 consumer 從所有 input task 拉自己的 partition | 每個 consumer 從所有 input task 拉 **所有** partition |
| 用途 | GROUP BY、Partitioned Join | Broadcast Hash Join |
| 搭配 | RepartitionExec | BroadcastExec |

### 結構體（:123-128）

```rust
pub struct NetworkBroadcastExec {
    properties: PlanProperties,             // 對外宣告 = input 的 partition 數
    input_stage: Stage,                     // 上游 Stage
    worker_connections: WorkerConnectionPool,
    metrics_collection: Arc<DashMap<TaskKey, Vec<pb::MetricsSet>>>,
}
```

### try_new() 的特殊邏輯（:135-168）

和其他 Network 節點不同，`try_new()` 會 **重建 BroadcastExec**：

```rust
pub fn try_new(input, query_id, stage_num, consumer_task_count, input_task_count) -> Result<Self> {
    // 要求 input 必須是 BroadcastExec
    let broadcast = input.as_any().downcast_ref::<BroadcastExec>()
        .ok_or("requires BroadcastExec input")?;

    // 取得 BroadcastExec 的子節點
    let child = broadcast.children()[0];

    // 用正確的 consumer_task_count 重建 BroadcastExec
    let broadcast_exec = Arc::new(BroadcastExec::new(child, consumer_task_count));

    // 對外宣告的 partition 數 = 原始 input 的 partition 數（不是放大後的）
    let properties = broadcast_exec.properties().clone()
        .with_partitioning(Partitioning::UnknownPartitioning(input_partition_count));
    // ...
}
```

### execute() 邏輯（:232-266）

```rust
fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<Stream> {
    let task_context = DistributedTaskContext::from_ctx(&context);

    // 關鍵差異：offset 基於 task_index 和 consumer partition count
    let off = self.properties.partitioning.partition_count() * task_context.task_index;

    let mut streams = Vec::with_capacity(self.input_stage.tasks.len());

    // 從「每一個」input task 都拉取同一個 partition 的資料
    for input_task_index in 0..self.input_stage.tasks.len() {
        let worker_connection = self.worker_connections.get_or_init_worker_connection(
            &self.input_stage,
            off..(off + self.properties.partitioning.partition_count()),
            input_task_index,
            &context,
        )?;
        let stream = worker_connection.stream_partition(off + partition, |meta| { ... })?;
        streams.push(stream);
    }

    // 用 select_all 合併所有 input task 的相同 partition
    Ok(RecordBatchStreamAdapter::new(self.schema(), futures::stream::select_all(streams)))
}
```

**和 NetworkShuffleExec 的 execute() 幾乎一樣**，差異在於 BroadcastExec 在 Worker 端
已經用快取機制確保每個 consumer 都能拿到完整的資料。

### 視覺化：多對多廣播

源碼中有詳細的 ASCII 圖（:77-116），展示了每個 `NetworkBroadcastExec` task 如何
從每個 input task 的 `BroadcastExec` 拉取資料。每個 `BroadcastExec` 有自己的快取，
`NetworkBroadcastExec` 負責合併所有 task 的部分結果。

### EXPLAIN 中的顯示

```
[Stage 1] => NetworkBroadcastExec: partitions_per_consumer=1, stage_partitions=3, input_tasks=3
```

---

## 4. NetworkCoalesceExec — 收攏結果

**檔案**：`src/execution_plans/network_coalesce.rs`

### 它是什麼？

把多個 Worker/task 的結果 **收攏到較少的 task**。最常見的場景：
最終結果需要合併到 Coordinator（1 個 task）。

是 DataFusion 原生 `CoalescePartitionsExec` 的分散式版本。

### 視覺化

源碼（:31-72）提供了兩種情況的 ASCII 圖：

**情況 1：多個 input task → 1 個 consumer task**

```
Stage 2 (3 tasks)                    Coordinator (1 task)
┌──────────┐                         ┌──────────────────┐
│ Worker-A │ ──── partitions ───────→│                  │
│  (task 0)│                         │ NetworkCoalesce  │
├──────────┤                         │    Exec          │
│ Worker-B │ ──── partitions ───────→│                  │
│  (task 1)│                         │  合併所有結果     │
├──────────┤                         │                  │
│ Worker-C │ ──── partitions ───────→│                  │
│  (task 2)│                         └──────────────────┘
└──────────┘
```

**情況 2：多個 input task → 多個 consumer task（不均勻分組）**

```
6 個 input tasks → 2 個 consumer tasks
consumer task 0 拉取 input task 0,1,2（最多 3 個一組）
consumer task 1 拉取 input task 3,4,5（3 個一組）

但如果是 5 → 2：
consumer task 0 拉取 input task 0,1,2（3 個一組）
consumer task 1 拉取 input task 3,4    （只有 2 個）
→ consumer task 1 多出的 partition 位置回傳 empty stream
```

### 結構體（:79-93）

```rust
pub struct NetworkCoalesceExec {
    properties: PlanProperties,                    // 輸出 partition 數 = input 的 * max_group_size
    input_stage: Stage,                            // 上游 Stage
    worker_connections: WorkerConnectionPool,
    metrics_collection: Arc<DashMap<TaskKey, Vec<pb::MetricsSet>>>,
}
```

### try_new() 的 partition 計算（:102-128）

```rust
pub fn try_new(input, query_id, num, task_count, input_task_count) -> Result<Self> {
    if task_count == 0 { return plan_err!("cannot be 0"); }

    // max_input_task_count = 每個 consumer task 最多負責幾個 input task
    let max_input_task_count = input_task_count.div_ceil(task_count).max(1);

    // 輸出 partition 數 = input 的 partition 數 * max_input_task_count
    // 這樣每個 consumer task 有足夠的 partition 空間
    Ok(Self {
        properties: scale_partitioning_props(input.properties(), |p| p * max_input_task_count),
        input_stage: Stage { ... },
        ...
    })
}
```

### task_group() 函式 — 分組演算法（:289-313）

```rust
fn task_group(input_task_count: usize, task_index: usize, task_count: usize) -> TaskGroup {
    // 把 input_task_count 個 input task 分成 task_count 組
    let base_tasks_per_group = input_task_count / task_count;      // 每組基本數量
    let groups_with_extra_task = input_task_count % task_count;    // 前幾組多 1 個

    let len = base_tasks_per_group + usize::from(task_index < groups_with_extra_task);
    let start_task = (task_index * base_tasks_per_group) + task_index.min(groups_with_extra_task);
    let max_len = base_tasks_per_group + usize::from(groups_with_extra_task > 0);

    TaskGroup { start_task, len, max_len }
}
```

`TaskGroup` 結構（:274-286）：

```rust
struct TaskGroup {
    start_task: usize,   // 這組從第幾個 input task 開始
    len: usize,          // 這組有幾個 input task
    max_len: usize,      // 所有組中最大的長度（用來對齊 partition 數）
}
```

**範例**：
```
7 input tasks, 3 consumer tasks:
  group 0: start=0, len=3, max_len=3  → task 0,1,2
  group 1: start=3, len=2, max_len=3  → task 3,4
  group 2: start=5, len=2, max_len=3  → task 5,6

前 7%3=1 個 group 多 1 個（所以 group 0 有 3 個）
```

### execute() 邏輯（:184-267）

```rust
fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<Stream> {
    let task_context = DistributedTaskContext::from_ctx(&context);

    // 計算每個 input task 對應多少個 partition
    let partitions_per_task = total_partitions / max_input_task_count;

    // 用 task_group() 計算我負責哪一組 input tasks
    let group = task_group(input_task_count, task_context.task_index, task_context.task_count);

    // partition 號碼 → 第幾個 input task + 第幾個子 partition
    let input_task_offset = partition / partitions_per_task;
    let target_partition = partition % partitions_per_task;

    // 如果超出這組的範圍（因為 max_len > len），回傳空串流
    if input_task_offset >= group.len {
        return Ok(EmptyRecordBatchStream);  // padding partition
    }

    let target_task = group.start_task + input_task_offset;

    // 向目標 Worker 拉取資料（只拉一個 task，不像 Shuffle 拉所有）
    let conn = self.worker_connections.get_or_init_worker_connection(
        &self.input_stage, 0..partitions_per_task, target_task, &context)?;
    Ok(conn.stream_partition(target_partition))
}
```

**和 NetworkShuffleExec 的關鍵差異**：
- Shuffle：每個 consumer task 從 **所有** input task 拉資料（select_all）
- Coalesce：每個 consumer task 只從 **一組** input task 拉資料（一個 stream）

### EXPLAIN 中的顯示

```
[Stage 2] => NetworkCoalesceExec: output_partitions=8, input_tasks=2
```

---

## 5. BroadcastExec — 本地快取 + 複製

**檔案**：`src/execution_plans/broadcast.rs`

### 它是什麼？

這是一個 **本地** 節點（不跨網路！）。它的作用是：
把一份資料 **快取起來**，讓多個消費者 task 可以讀取同一份資料。

### 和 NetworkBroadcastExec 的關係

```
NetworkBroadcastExec (跨網路)
  └─ CoalescePartitionsExec
       └─ BroadcastExec (本地快取)     ← 這個！
            └─ DataSourceExec
```

`BroadcastExec` 負責本地快取，`NetworkBroadcastExec` 負責跨網路傳輸。

### 結構體（:72-77）

```rust
pub struct BroadcastExec {
    input: Arc<dyn ExecutionPlan>,
    consumer_task_count: usize,                          // 有幾個消費者 task
    properties: PlanProperties,                          // 宣告 N*M 個虛擬 partition
    queues: Vec<OnceLock<Result<StreamAndTask, Arc<DataFusionError>>>>,
    //      ^^^^^^^^^^^ 每個 real partition 一個 OnceLock
}

type StreamAndTask = (SegQueue<SendableRecordBatchStream>, Arc<SpawnedTask<()>>);
```

### 核心概念：虛擬 partition

假設 input 有 N=3 個 partition，消費者有 M=2 個 task：

```
BroadcastExec 宣告有 N*M = 6 個虛擬 partition

虛擬 partition 0 → 實際 partition 0（= 0 % 3）← 第 1 個消費者
虛擬 partition 1 → 實際 partition 1（= 1 % 3）
虛擬 partition 2 → 實際 partition 2（= 2 % 3）
虛擬 partition 3 → 實際 partition 0（= 3 % 3）← 第 2 個消費者，從快取讀
虛擬 partition 4 → 實際 partition 1（= 4 % 3）← 從快取讀
虛擬 partition 5 → 實際 partition 2（= 5 % 3）← 從快取讀
```

### BroadcastQueue — 核心快取機制（:222-269）

```rust
struct BroadcastQueue<T: Clone> {
    entries: Arc<Mutex<Vec<T>>>,                        // 儲存所有 batch
    notify: tokio::sync::watch::Sender<BroadcastState>, // 通知消費者有新資料
}

struct BroadcastState {
    len: usize,     // 目前有幾個 batch
    closed: bool,   // 生產者是否結束
}
```

**push() 方法**（:251-260）：
1. 把 batch 加入 `entries` Vec
2. 更新 `BroadcastState.len`
3. 透過 `watch::Sender::send()` 通知所有消費者

**Drop 時**（:263-269）：把 `closed` 設為 `true`，通知消費者不會再有新資料。

### BroadcastConsumer — 消費者串流（:272-307）

```rust
struct BroadcastConsumer<T> {
    index: usize,                                // 已讀到第幾個 batch
    entries: Arc<Mutex<Vec<T>>>,                 // 和 Queue 共享的 batch 列表
    notify: WatchStream<BroadcastState>,         // 接收通知
    state: BroadcastState,                       // 最新狀態快取
}
```

`poll_next()` 的邏輯（:282-306）：

```rust
fn poll_next(self, cx) -> Poll<Option<T>> {
    loop {
        // 1. 如果有新的 batch 可讀，直接從 entries 取
        if self.index < self.state.len {
            let entry = self.entries.lock().unwrap().get(self.index).cloned();
            if let Some(v) = entry {
                self.index += 1;
                return Poll::Ready(Some(v));
            }
        }

        // 2. 如果已關閉且沒更多資料，結束
        if self.state.closed {
            return Poll::Ready(None);
        }

        // 3. 否則等待 watch 通知
        match Pin::new(&mut self.notify).poll_next(cx) {
            Poll::Ready(Some(state)) => { self.state = state; }
            Poll::Ready(None) => { self.state.closed = true; }
            Poll::Pending => return Poll::Pending,
        }
    }
}
```

**重點**：消費者可以「追上」生產者。如果消費者加入時生產者已經產出了一些 batch，
消費者會從 `index=0` 開始重頭讀取所有已快取的 batch。這保證了 **late consumer** 的正確性。

### execute() 的完整流程（:152-209）

```rust
fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<Stream> {
    // 1. 虛擬 → 實際 partition 映射
    let real_partition = partition % self.input_partition_count();

    // 2. OnceLock：確保每個 real partition 只初始化一次
    let queue_or_err = self.queues[real_partition].get_or_init(|| {
        // 2a. 建立 BroadcastQueue
        let queue = BroadcastQueue::new();

        // 2b. 為每個消費者建立一個 consumer stream，放入 SegQueue
        let consumers = SegQueue::new();
        for _ in 0..self.consumer_task_count {
            consumers.push(Box::pin(RecordBatchStreamAdapter::new(
                self.schema(),
                queue.new_consumer().map(|msg| match msg {
                    Ok((batch, _reservation)) => Ok(batch),
                    Err(e) => Err(DataFusionError::Shared(e)),
                }),
            )));
        }

        // 2c. Spawn 生產者任務
        let pool = Arc::clone(context.memory_pool());
        let mut stream = input.execute(real_partition, context)?;
        let task = SpawnedTask::spawn(async move {
            let mem_consumer = MemoryConsumer::new(format!("BroadcastExec[{real_partition}]"));
            while let Some(msg) = stream.next().await {
                match msg {
                    Ok(record_batch) => {
                        // 每個 batch 都追蹤記憶體使用量
                        let mut reservation = mem_consumer.clone_with_new_id().register(&pool);
                        reservation.grow(record_batch.get_array_memory_size());
                        queue.push(Ok((record_batch, Arc::new(reservation))));
                    }
                    Err(err) => {
                        queue.push(Err(Arc::new(err)));
                        break;
                    }
                }
            }
        });

        Ok((consumers, Arc::new(task)))
    });

    // 3. 從 SegQueue 彈出一個 consumer stream
    let (consumer, task) = match queue_or_err {
        Ok((consumers, task)) => (consumers.pop(), Arc::clone(task)),
        Err(err) => return Err(DataFusionError::Shared(err.clone())),
    };

    // 4. 包裝：inspect 確保 task 的生命週期延續到 stream 被消費完
    Ok(Box::pin(RecordBatchStreamAdapter::new(
        self.schema(),
        consumer.inspect(move |_| { let _ = &task; }),
    )))
}
```

### 記憶體管理

每個 batch 在 push 進 queue 時會透過 `MemoryConsumer` 註冊記憶體使用（:182-183）。
`reservation` 被包在 `Arc` 中和 batch 一起傳遞，當最後一個消費者讀完並 drop 時，記憶體才會釋放。

### 測試覆蓋（:309-558）

測試涵蓋了多種場景：
- `broadcast_exec_reuses_queue_for_virtual_partitions`：驗證 partition 只執行一次
- `broadcast_exec_maps_partitions_by_modulo`：驗證 modulo 映射正確
- `broadcast_exec_queue_survives_cancellation`：消費者取消不影響其他消費者
- `broadcast_exec_continues_after_consumer_cancel`：消費者 drop 後 queue 繼續運作
- `broadcast_exec_replay_for_late_consumer`：晚加入的消費者能讀到完整資料

### EXPLAIN 中的顯示

```
BroadcastExec: input_partitions=3, consumer_tasks=2, output_partitions=6
```

---

## 6. PartitionIsolatorExec — 每個 task 只做自己的工作

**檔案**：`src/execution_plans/partition_isolator.rs`

### 它是什麼？

分散式場景的關鍵問題：**同一份計畫** 被發送給多個 Worker，
但每個 Worker 只應該處理 **屬於自己的 partition**。
`PartitionIsolatorExec` 就是解決這個問題的。

源碼中有詳細的 ASCII 圖（:29-53）展示了 3 個 task 如何各自只看到部分 partition。

### 結構體（:55-60）

```rust
pub struct PartitionIsolatorExec {
    input: Arc<dyn ExecutionPlan>,      // 子計畫（通常是 DataSourceExec）
    properties: PlanProperties,         // 對外宣告的 partition 數（= 每個 task 的份額）
    n_tasks: usize,                     // 總共幾個 task
    metrics: ExecutionPlanMetricsSet,
}
```

`new()`（:63-79）中計算對外宣告的 partition 數：

```rust
// 用 partition_groups 的第一組的長度作為對外宣告的 partition 數
let partition_count = Self::partition_groups(input_partitions, n_tasks)[0].len();
```

### partition_groups() 演算法（:81-94）

把 M 個 partition 盡量均勻分給 N 個 task：

```rust
fn partition_groups(input_partitions: usize, n_tasks: usize) -> Vec<Vec<usize>> {
    let q = input_partitions / n_tasks;   // 商
    let r = input_partitions % n_tasks;   // 餘數

    // 前 r 個 task 多分 1 個 partition
    let mut off = 0;
    (0..n_tasks)
        .map(|i| q + if i < r { 1 } else { 0 })  // 前 r 個多 1
        .map(|n| {
            let result = (off..(off + n)).collect();
            off += n;
            result
        })
        .collect()
}
```

**測試範例**（:201-227）：
```
partition_groups(2, 1)   → [[0, 1]]
partition_groups(6, 2)   → [[0,1,2], [3,4,5]]
partition_groups(6, 3)   → [[0,1], [2,3], [4,5]]
partition_groups(6, 4)   → [[0,1], [2,3], [4], [5]]
partition_groups(10, 3)  → [[0,1,2,3], [4,5,6], [7,8,9]]
partition_groups(10, 4)  → [[0,1,2], [3,4,5], [6,7], [8,9]]
```

### execute() 邏輯（:152-190）

```rust
fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<Stream> {
    let task_context = DistributedTaskContext::from_ctx(&context);
    let input_partitions = self.input.output_partitioning().partition_count();

    // 根據 task_index 取得自己的分組
    let partition_group = Self::partition_group(
        input_partitions,
        task_context.task_index,
        task_context.task_count,
    );
    // 例如 task_index=1 → partition_group = [4, 5, 6]

    // partition 0 → 實際 partition 4
    // partition 1 → 實際 partition 5
    match partition_group.get(partition) {
        Some(actual_partition_number) => {
            if *actual_partition_number >= input_partitions {
                Ok(EmptyRecordBatchStream)  // 超出實際範圍
            } else {
                // 執行實際的 partition，同時記錄 output_rows
                Ok(self.input.execute(*actual_partition_number, context)?
                    .inspect_ok(move |v| metric.add(v.num_rows())))
            }
        }
        None => Ok(EmptyRecordBatchStream),  // partition 號超出分組範圍
    }
}
```

### DisplayAs 實作（:105-125）

顯示一個視覺化的對照表：

```
PartitionIsolatorExec: t0:[p0,p1,__] t1:[__,__,p0]
```

`__` 表示該 task 不處理這個 partition。

### EXPLAIN 中的顯示

```
PartitionIsolatorExec: t0:[p0,p1,__] t1:[__,__,p0] t2:[__,__,__]
```

---

## 7. ChildrenIsolatorUnionExec — 分散式 Union

**檔案**：`src/execution_plans/children_isolator_union.rs`

### 它是什麼？

處理 `UNION ALL` 的分散式版本。普通的 `UnionExec` 會讓每個 Worker 跑所有子計畫，
但 `ChildrenIsolatorUnionExec` 讓 **不同 task 跑不同子計畫**。

### 為什麼需要它？

```sql
SELECT * FROM table_a    -- 3 個檔案
UNION ALL
SELECT * FROM table_b    -- 2 個檔案
UNION ALL
SELECT * FROM table_c    -- 1 個檔案
```

如果有 3 個 task，可以這樣分配：

```
task 0：跑 table_a
task 1：跑 table_b
task 2：跑 table_c
```

而不是每個 task 都跑三個表。

源碼中有三個詳細的 ASCII 圖（:39-83）分別展示：
- `task_count == children.len()` 的簡單情況
- `task_count < children.len()`：一個 task 跑多個 children
- `task_count > children.len()`：一個 child 被分割給多個 task

### 結構體（:85-96）

```rust
pub struct ChildrenIsolatorUnionExec {
    properties: PlanProperties,
    metrics: ExecutionPlanMetricsSet,
    children: Vec<Arc<dyn ExecutionPlan>>,       // 所有子計畫
    task_idx_map: Vec<                           // 外層 = task index
        Vec<(
            usize,                               // child index
            DistributedTaskContext,               // 這個 child 在這個 task 的上下文
        )>,
    >,
}
```

### from_children_and_task_counts()（:99-147）

建構函式接收每個 child 的 task count 和總 task budget：

```rust
pub fn from_children_and_task_counts(
    children: impl IntoIterator<Item = Arc<dyn ExecutionPlan>>,
    children_task_count: impl IntoIterator<Item = usize>,  // 每個 child 需要幾個 task
    task_count: usize,                                      // 總共可用幾個 task
) -> Result<Self> {
    // 1. 呼叫 split_children() 計算分配
    let task_idx_map = split_children(task_count_per_children, task_count)?;

    // 2. 計算每個 task 的 partition 數量
    //    因為不同 task 跑不同 children，partition 數可能不同
    //    對外宣告最大值，其餘 task 回傳 empty stream
    let partition_count = partition_counts.iter().max();

    // 3. 利用 UnionExec 計算 properties（偷懶但有效）
    let properties = UnionExec::try_new(children.clone())?.properties().clone();
    properties.partitioning = Partitioning::UnknownPartitioning(*partition_count);
}
```

### split_children() 演算法 — 核心（:368-447）

這個函式把子計畫的 task 需求分配到有限的 task budget 中。像是一個 LeetCode 題目。

**演算法步驟**：

**Step 1：修剪多餘的 task（:393-408）**

```rust
// 如果總需求 > budget，要修剪
let mut tasks_to_trim = total_children_tasks - task_count_budget;
while tasks_to_trim > 0 {
    // 找到 task 需求最大的 child
    let max_idx = task_count_per_children.iter().position_of_max();

    // 如果最大的已經是 1，不能再減了
    if max_child_task_count_value == 1 { break; }

    // 把最大的減 1（優先修剪最大的，保持均勻）
    task_count_per_children[max_idx] -= 1;
    tasks_to_trim -= 1;
}
```

**Step 2：分配到 task slots（:410-444）**

```rust
// 計算每個 task slot 可以放幾個 child task
let base_per_task = total_child_tasks / task_count_budget;
let extra = total_child_tasks % task_count_budget;

// 前 extra 個 slot 多放一個
for (child_idx, child_task_count) in task_count_per_children.iter().enumerate() {
    for task_i in 0..child_task_count {
        result[task_idx].push((child_idx, DistributedTaskContext {
            task_index: task_i,
            task_count: child_task_count,
        }));
        // 如果當前 slot 滿了，移到下一個
    }
}
```

**範例**（源碼中的測試 :453-531）：

```
split_children([1, 1, 1], 3) → [[(0, 0/1)], [(1, 0/1)], [(2, 0/1)]]
  → task 0 跑 child 0, task 1 跑 child 1, task 2 跑 child 2

split_children([1, 1, 1], 2) → [[(0, 0/1), (1, 0/1)], [(2, 0/1)]]
  → task 0 同時跑 child 0 和 child 1

split_children([1, 2, 3], 5) → [[(0, 0/1)], [(1, 0/2)], [(1, 1/2)], [(2, 0/2)], [(2, 1/2)]]
  → child 2 原本要 3 task，修剪為 2（因為預算只有 5）

split_children([1, 2, 3], 3) → [[(0, 0/1)], [(1, 0/1)], [(2, 0/1)]]
  → 全部修剪到 1 task
```

### execute() 邏輯（:218-256）

```rust
fn execute(&self, mut partition: usize, context: Arc<TaskContext>) -> Result<Stream> {
    let d_ctx = DistributedTaskContext::from_ctx(&context);

    // 1. 查表：這個 task 要跑哪些 children
    let children = self.task_idx_map[d_ctx.task_index].clone();

    let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);

    // 2. partition 按順序對應到不同 child 的 partition
    for (child_idx, child_task_ctx) in children {
        let input = &self.children[child_idx];

        if partition < input.output_partitioning().partition_count() {
            // 3. 用隔離的 DistributedTaskContext 執行這個 child
            //    這樣 child 內部的 PartitionIsolatorExec 會用正確的 task_index
            let context = Arc::new(task_ctx_with_extension(context.as_ref(), child_task_ctx));
            let stream = input.execute(partition, context)?;

            // 4. 用 ObservedStream 包裝，記錄 metrics
            return Ok(Box::pin(ObservedStream::new(stream, baseline_metrics, None)));
        } else {
            // 5. 這個 child 的 partition 都不是我的，跳到下一個 child
            partition -= input.output_partitioning().partition_count();
        }
    }

    Ok(EmptyRecordBatchStream)  // 超出範圍
}
```

### ObservedStream — metrics 觀察器（:261-320）

```rust
pub(crate) struct ObservedStream {
    inner: SendableRecordBatchStream,
    baseline_metrics: BaselineMetrics,
    fetch: Option<usize>,    // LIMIT 用，可選
    produced: usize,         // 已產出的行數
}
```

從 DataFusion 源碼複製過來，讓 Union 節點也能有 metrics。
如果有 `fetch` 限制，會在 `limit_reached()` 中自動截斷 batch。

### EXPLAIN 中的顯示

```
DistributedUnionExec: t0:[c0] t1:[c1(0/2)] t2:[c1(1/2)]
```

意思是：task 0 跑 child 0，task 1 跑 child 1 的前半（task 0/2），task 2 跑 child 1 的後半（task 1/2）。

---

## 8. MetricsWrapperExec — 透明 Metrics 包裝

**檔案**：`src/execution_plans/metrics.rs`

### 它是什麼？

一個完全透明的 `ExecutionPlan` 包裝器。它 **不執行任何計算**，
只是把自訂的 `MetricsSet` 附加到一個現有的 plan 節點上。

### 為什麼需要它？

分散式查詢的 metrics 是從 Worker 回傳的（透過 Flight metadata），
但 DataFusion 原生的 metrics 系統只能從 `plan.metrics()` 讀取。
`MetricsWrapperExec` 橋接了這個差距：把遠端收集的 metrics 注入到本地計畫中。

### 結構體（:14-18）

```rust
pub(crate) struct MetricsWrapperExec {
    inner: Arc<dyn ExecutionPlan>,    // 被包裝的真實節點
    metrics: MetricsSet,              // 自訂的 metrics
}
```

### 關鍵特性

- **顯示時透明**：`DisplayAs` 直接委託給 `inner`（:27-31），所以在 EXPLAIN 中看不到它
- **Debug 時可見**：Debug 實作會標示 `MetricsWrapperExec`（:34-38）
- **execute() 會 panic**（:63-69）：這個節點 **不應該被執行**，
  它只在 metrics 收集階段使用
- **metrics() 回傳自訂值**（:72-74）：`Some(self.metrics.clone())`
- **children 透明**（:49-51）：直接委託給 `inner.children()`

### 在哪裡被使用？

在 `task_metrics_rewriter.rs` 中，`rewrite_distributed_plan_with_metrics()` 會用
`MetricsWrapperExec` 包裝每個節點，注入從 Worker 收集的 metrics：

```rust
// 每個 NetworkBoundary 被包成：
let network_boundary = MetricsWrapperExec::new(network_boundary, plan.metrics().unwrap_or_default());
Arc::new(network_boundary)
```

---

## 所有節點的關係圖

```
                        DistributedExec
                        （唯一入口，1 partition）
                        （distributed.rs:50-54）
                              │
                   ┌──────────┴──────────┐
                   │  原生 DataFusion 節點  │
                   │ (Projection, Sort...) │
                   └──────────┬──────────┘
                              │
                    NetworkCoalesceExec
                    （收攏多 task → 少 task）
                    （network_coalesce.rs:79-93）
                              │
                   ┌──────────┴──────────┐
                   │  原生 DataFusion 節點  │
                   └──────────┬──────────┘
                              │
              ┌───────────────┼───────────────┐
              │               │               │
     NetworkShuffleExec  NetworkBroadcastExec  │
     （Hash 重分區）      （廣播小表）          │
     （network_shuffle    （network_broadcast  │
      .rs:107-121）        .rs:123-128）       │
              │               │               │
              │          BroadcastExec         │
              │          （本地快取）           │
              │          （broadcast.rs:72-77） │
              │               │               │
              └───────┬───────┘               │
                      │                       │
             PartitionIsolatorExec   ChildrenIsolatorUnionExec
             （隔離 partition）       （隔離 Union 子計畫）
             （partition_isolator     （children_isolator_union
              .rs:55-60）              .rs:85-96）
                      │                       │
                 DataSourceExec          多個 DataSourceExec
                 （原生）                （原生）

MetricsWrapperExec（metrics.rs:14-18）
    → 不在正常執行路徑上，只用於 metrics 收集階段
```

---

## 共用模式與設計原則

### 1. NetworkBoundary trait

`NetworkShuffleExec`、`NetworkCoalesceExec`、`NetworkBroadcastExec` 都實作了 `NetworkBoundary`：

```rust
trait NetworkBoundary {
    fn input_stage(&self) -> &Stage;
    fn with_input_stage(&self, input_stage: Stage) -> Result<Arc<dyn ExecutionPlan>>;
}
```

讓 `DistributedExec::prepare_plan()` 可以統一遍歷和修改所有網路邊界。

### 2. DistributedTaskContext

所有需要知道「我是第幾個 task」的節點都透過 `DistributedTaskContext::from_ctx()` 取得：

```rust
let task_context = DistributedTaskContext::from_ctx(&context);
// task_context.task_index  → 我是第幾個 task
// task_context.task_count  → 總共幾個 task
```

### 3. WorkerConnectionPool

`NetworkShuffleExec`、`NetworkCoalesceExec`、`NetworkBroadcastExec` 共用連線池模式：

```rust
// 每個 input task 一條 gRPC stream
let conn = self.worker_connections.get_or_init_worker_connection(
    &self.input_stage,   // 上游 Stage 資訊
    partition_range,     // 要拉取的 partition 範圍
    input_task_index,    // 目標 input task
    &context,            // TaskContext
)?;
let stream = conn.stream_partition(partition_number, |metadata| { ... })?;
```

### 4. Metrics 收集模式

三個 Network 節點都用相同方式從 Worker 收集 metrics：

```rust
metrics_collection: Arc<DashMap<TaskKey, Vec<pb::MetricsSet>>>
```

在 `stream_partition` 的 callback 中，從 Flight metadata 提取 metrics：

```rust
worker_connection.stream_partition(partition, |meta| {
    if let Some(Content::MetricsCollection(m)) = meta.content {
        for task_metrics in m.tasks {
            if let Some(task_key) = task_metrics.task_key {
                metrics_collection.insert(task_key, task_metrics.metrics);
            }
        }
    }
})
```

---

## 源碼位置速查

| 節點 | 檔案 | 結構體行號 | execute() 行號 | 關鍵方法 |
|------|------|-----------|---------------|---------|
| DistributedExec | `distributed.rs` | `:50-54` | `:209-252` | prepare_plan `:89-172` |
| NetworkShuffleExec | `network_shuffle.rs` | `:107-121` | `:227-261` | try_new `:128-171` |
| NetworkBroadcastExec | `network_broadcast.rs` | `:123-128` | `:232-266` | try_new `:135-168` |
| NetworkCoalesceExec | `network_coalesce.rs` | `:79-93` | `:184-267` | try_new `:102-128`, task_group `:289-313` |
| BroadcastExec | `broadcast.rs` | `:72-77` | `:152-209` | BroadcastQueue `:222-269`, BroadcastConsumer `:272-307` |
| PartitionIsolatorExec | `partition_isolator.rs` | `:55-60` | `:152-190` | partition_groups `:81-94` |
| ChildrenIsolatorUnionExec | `children_isolator_union.rs` | `:85-96` | `:218-256` | split_children `:368-447` |
| MetricsWrapperExec | `metrics.rs` | `:14-18` | `:63-69` (panics) | metrics `:72-74` |
| (common) | `common.rs` | — | — | scale_partitioning `:16-25` |
