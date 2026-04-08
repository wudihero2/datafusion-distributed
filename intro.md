# DataFusion Distributed — 新手導覽

> 從範例出發，逐步理解架構、源碼與設計原理。

---

## 目錄

1. [專案定位](#1-專案定位)
2. [快速上手：跑起你的第一個範例](#2-快速上手跑起你的第一個範例)
3. [從範例理解核心概念](#3-從範例理解核心概念)
4. [專案目錄結構總覽](#4-專案目錄結構總覽)
5. [源碼導讀：核心模組](#5-源碼導讀核心模組)
6. [一條 SQL 的分散式執行旅程](#6-一條-sql-的分散式執行旅程)
7. [關鍵設計原則](#7-關鍵設計原則)
8. [測試體系](#8-測試體系)
9. [進階閱讀路線](#9-進階閱讀路線)

---

## 1. 專案定位

**datafusion-distributed** 是一個為 [Apache DataFusion](https://github.com/apache/datafusion) 加上分散式執行能力的函式庫。它的核心理念：

- **貼近原生 DataFusion**：API 幾乎不變，現有單節點程式只需少量改動即可分散式化。
- **不預設網路方案**：使用者自行決定如何連接 Worker（TCP、in-memory、甚至 Unix socket 都行）。
- **沒有專職 Coordinator**：任何節點既可以是 Coordinator 也可以是 Worker，保持基礎設施簡單。

---

## 2. 快速上手：跑起你的第一個範例

### 2.1 環境準備

```bash
# 確認 Rust 工具鏈（專案鎖定 1.88.0）
rustup show

# 編譯專案
cargo build
```

### 2.2 最簡單的方式：In-Memory Cluster

不需要任何網路設定，一行指令啟動 16 個 in-memory Worker 並執行查詢：

```bash
cargo run --example in_memory_cluster -- "SELECT station, COUNT(*) FROM weather GROUP BY station"
```

加上 `--show-distributed-plan` 可以看到分散式執行計畫：

```bash
cargo run --example in_memory_cluster -- \
  "SELECT station, COUNT(*) FROM weather GROUP BY station" \
  --show-distributed-plan
```

### 2.3 真正的多進程方式：Localhost Cluster

```bash
# Terminal 1：啟動 Worker（port 8080）
cargo run --example localhost_worker -- 8080

# Terminal 2：啟動另一個 Worker（port 8081）
cargo run --example localhost_worker -- 8081

# Terminal 3：執行分散式查詢
cargo run --example localhost_run -- \
  "SELECT COUNT(*) FROM weather" \
  --cluster-ports 8080,8081
```

---

## 3. 從範例理解核心概念

### 3.1 Worker — 執行計算的節點

`examples/localhost_worker.rs`（僅 25 行）：

```rust
Server::builder()
    .add_service(Worker::default().into_worker_server())
    .serve(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), args.port))
    .await?;
```

一個 Worker 就是一個 gRPC server。它接收序列化的執行計畫，在本地執行後將 Arrow RecordBatch 串流回去。

### 3.2 WorkerResolver — 「去哪裡找 Worker？」

使用者需要實作 `WorkerResolver` trait，告訴系統有哪些 Worker 可用：

```rust
impl WorkerResolver for LocalhostWorkerResolver {
    fn get_urls(&self) -> Result<Vec<Url>, DataFusionError> {
        Ok(self.ports.iter()
            .map(|port| Url::parse(&format!("http://localhost:{port}")).unwrap())
            .collect())
    }
}
```

### 3.3 ChannelResolver — 「怎麼連到 Worker？」

`ChannelResolver` 負責將 URL 轉換成實際的 gRPC 連線。系統提供 `DefaultChannelResolver`（HTTP/2），你也可以自訂（如 in-memory 範例用 tokio duplex）：

```rust
impl ChannelResolver for InMemoryChannelResolver {
    async fn get_worker_client_for_url(&self, _: &url::Url)
        -> Result<WorkerServiceClient<BoxCloneSyncChannel>, DataFusionError>
    {
        Ok(self.channel.clone())
    }
}
```

### 3.4 DistributedExt — 黏合一切的擴展 Trait

在 `SessionStateBuilder` 上呼叫擴展方法即可啟用分散式能力：

```rust
let state = SessionStateBuilder::new()
    .with_default_features()
    .with_distributed_worker_resolver(my_resolver)         // 設定 Worker 來源
    .with_distributed_channel_resolver(my_channel)          // 設定連線方式
    .with_physical_optimizer_rule(Arc::new(DistributedPhysicalOptimizerRule))  // 啟用分散式優化
    .with_distributed_files_per_task(1)?                    // 每個 task 處理幾個檔案
    .build();
```

之後就用標準的 DataFusion API 查詢：

```rust
let ctx = SessionContext::from(state);
ctx.register_parquet("weather", "testdata/weather", ParquetReadOptions::default()).await?;
let df = ctx.sql("SELECT COUNT(*) FROM weather").await?;
```

---

## 4. 專案目錄結構總覽

```
datafusion-distributed/
├── src/                          # 核心函式庫
│   ├── lib.rs                    # 公開 API 入口
│   ├── distributed_ext.rs        # DistributedExt trait（主要 API）
│   ├── distributed_planner/      # 分散式計畫優化器
│   ├── execution_plans/          # 分散式執行計畫節點
│   ├── worker/                   # Worker gRPC 服務實作
│   ├── networking/               # WorkerResolver / ChannelResolver
│   ├── metrics/                  # 指標收集與回報
│   ├── observability/            # 即時監控服務
│   ├── stage.rs                  # Stage 抽象（分散式工作單元）
│   ├── protobuf/                 # Protobuf 編解碼擴充
│   └── common/                   # 共用工具函式
├── examples/                     # 可執行範例
├── cli/                          # 分散式 DataFusion CLI
├── console/                      # 叢集監控 TUI
├── benchmarks/                   # TPC-H / TPC-DS / ClickBench 基準測試
├── tests/                        # 整合測試
├── testdata/                     # 測試資料集
└── docs/                         # Sphinx 文件
```

**Workspace 成員**：`benchmarks`、`cli`、`console` 各自是獨立的 crate，主函式庫是根目錄的 `datafusion-distributed`。

---

## 5. 源碼導讀：核心模組

建議依照以下順序閱讀：

### Level 1：介面層（先看「用什麼」）

| 檔案 | 說明 |
|------|------|
| `src/lib.rs` | 公開 API 清單，一眼看懂對外暴露了什麼 |
| `src/distributed_ext.rs` | `DistributedExt` trait，所有 builder 擴展方法在此 |
| `src/networking/worker_resolver.rs` | `WorkerResolver` trait 定義 |
| `src/networking/channel_resolver.rs` | `ChannelResolver` trait 定義 |

### Level 2：計畫改寫（理解「怎麼分散」）

| 檔案 | 說明 |
|------|------|
| `src/distributed_planner/distributed_physical_optimizer_rule.rs` | 核心優化規則，將單節點計畫改寫成分散式計畫 |
| `src/distributed_planner/plan_annotator.rs` | 為計畫節點標註分散式提示 |
| `src/distributed_planner/network_boundary.rs` | 定義「網路邊界」概念 |
| `src/distributed_planner/insert_broadcast.rs` | 插入 Broadcast 操作 |
| `src/stage.rs` | `Stage` / `ExecutionTask` — 分散式工作的調度單元 |

### Level 3：執行層（理解「怎麼跑」）

| 檔案 | 說明 |
|------|------|
| `src/execution_plans/distributed.rs` | `DistributedExec` — 協調分散式執行 |
| `src/execution_plans/network_shuffle.rs` | `NetworkShuffleExec` — 跨 Worker 資料重分區 |
| `src/execution_plans/network_broadcast.rs` | `NetworkBroadcastExec` — 廣播資料到所有 Worker |
| `src/execution_plans/network_coalesce.rs` | `NetworkCoalesceExec` — 合併多 Worker 的結果 |
| `src/execution_plans/broadcast.rs` | `BroadcastExec` — 本地廣播 |

### Level 4：Worker 服務（理解「節點做什麼」）

| 檔案 | 說明 |
|------|------|
| `src/worker/worker.proto` | Worker gRPC 服務定義 |
| `src/worker/worker_service.rs` | gRPC 服務實作 |
| `src/worker/impl_set_plan.rs` | 接收並反序列化執行計畫 |
| `src/worker/impl_execute_task.rs` | 執行具體的 Task |
| `src/worker/worker_connection_pool.rs` | Worker 間連線池 |

### Level 5：可觀測性與指標

| 檔案 | 說明 |
|------|------|
| `src/metrics/task_metrics_collector.rs` | Task 層級指標收集 |
| `src/metrics/latency_metric.rs` | 延遲指標（min/max/avg/p50/p75/p95/p99） |
| `src/observability/service.rs` | 即時監控 gRPC 服務 |

---

## 6. 一條 SQL 的分散式執行旅程（搭配源碼）

以 `SELECT "RainToday", COUNT(*) FROM weather GROUP BY "RainToday"` 在 3 個 Worker 上執行為例，
完整走一遍從 Server 啟動 → Client 改寫計畫 → 傳遞計畫 → Worker 執行 → Worker 間交換資料 → 收集結果 的全流程。

---

### Step 0：啟動 Worker Server

在查詢之前，Worker 必須先跑起來。每個 Worker 是一個 gRPC server：

```rust
// examples/localhost_worker.rs
Server::builder()
    .add_service(Worker::default().into_worker_server())
    .serve(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080))
    .await?;
```

**源碼追蹤**：`Worker::into_worker_server()`（`worker_service.rs:133`）將 `Worker` 包裝成
`WorkerServiceServer`，設定 `max_decoding_message_size(usize::MAX)` 避免內部通訊的大小限制。

`Worker` 結構體本身（`worker_service.rs:34-43`）包含：
- `task_data_entries`：TTL 60 秒的 moka cache，用來暫存接收到的執行計畫
- `session_builder`：控制 Worker 收到計畫後如何建立 SessionState
- `hooks`：可插入的 plan 變換回呼

Worker 對外暴露兩個 gRPC method（`worker_service.rs:169-199`）：

| gRPC Method | 用途 |
|-------------|------|
| `coordinator_channel(stream)` | 接收 `SetPlanRequest`，反序列化並快取執行計畫 |
| `execute_task(request)` | 根據指定的 partition 範圍執行計畫，串流 `FlightData` 回去 |

---

### Step 1：Client 建立分散式 Session

```rust
// examples/localhost_run.rs
let state = SessionStateBuilder::new()
    .with_default_features()
    .with_distributed_worker_resolver(localhost_resolver)     // 告訴系統有哪些 Worker
    .with_physical_optimizer_rule(Arc::new(DistributedPhysicalOptimizerRule))
    .with_distributed_files_per_task(1)?                      // 每個 task 處理 1 個檔案
    .build();

let ctx = SessionContext::from(state);
ctx.register_parquet("weather", "testdata/weather", ParquetReadOptions::default()).await?;
```

關鍵在 `with_physical_optimizer_rule(DistributedPhysicalOptimizerRule)` — 這讓 DataFusion
在產生 physical plan 時，會呼叫我們的分散式優化器。

---

### Step 2：DataFusion 產生單節點 Physical Plan

```rust
let df = ctx.sql(r#"SELECT "RainToday", COUNT(*) FROM weather GROUP BY "RainToday""#).await?;
let plan = df.create_physical_plan().await?;
```

DataFusion 先按原本的方式產生 **單節點** physical plan：

```
AggregateExec(mode=Final)
  └─ RepartitionExec(Hash)
       └─ AggregateExec(mode=Partial)
            └─ DataSourceExec(3 parquet files)
```

---

### Step 3：DistributedPhysicalOptimizerRule 改寫計畫

**源碼入口**：`distributed_physical_optimizer_rule.rs:43-69`

`optimize()` 方法依序執行三個步驟：

```rust
// Step 3a: 插入 Broadcast（如果有 CollectLeft Join）
plan = insert_broadcast_execs(plan, cfg)?;                    // :57

// Step 3b: 標註計畫 — 決定每個節點需要幾個 task、哪裡需要 network boundary
let annotated = annotate_plan(plan, cfg)?;                    // :59

// Step 3c: 根據標註，實際插入 NetworkShuffle/Coalesce/Broadcast 節點
let distributed = distribute_plan(annotated, cfg, query_id, &mut stage_id)?;  // :62
```

**`distribute_plan()`**（`:87-168`）遞迴走訪計畫樹，遇到標註的 boundary 時：

- `PlanOrNetworkBoundary::Shuffle` → 插入 `NetworkShuffleExec`（`:121-129`）
- `PlanOrNetworkBoundary::Coalesce` → 插入 `NetworkCoalesceExec`（`:139-147`）
- `PlanOrNetworkBoundary::Broadcast` → 插入 `NetworkBroadcastExec`（`:157-165`）
- 葉節點 → 透過 `TaskEstimator::scale_up_leaf_node()` 放大平行度（`:104-110`）

最終用 `DistributedExec::new(distributed)`（`:68`）包裝，產生如下計畫：

```
┌───── DistributedExec ── Tasks: t0:[p0]
│ AggregateExec(mode=FinalPartitioned)
│   [Stage 2] => NetworkCoalesceExec: input_tasks=2
└──────────────────────────────────────
  ┌───── Stage 2 ── Tasks: t0:[p0..p3] t1:[p0..p3]
  │ AggregateExec(mode=FinalPartitioned)
  │   [Stage 1] => NetworkShuffleExec: input_tasks=3
  └──────────────────────────────────────
    ┌───── Stage 1 ── Tasks: t0:[p0..p7] t1:[p0..p7] t2:[p0..p7]
    │ RepartitionExec(Hash)
    │   AggregateExec(mode=Partial)
    │     PartitionIsolatorExec
    │       DataSourceExec(3 parquet files)
    └──────────────────────────────────────
```

計畫被切成 **兩個 Stage**：
- **Stage 1**（3 個 task）：讀 parquet、局部聚合、按 key hash 重分區
- **Stage 2**（2 個 task）：最終聚合

---

### Step 4：DistributedExec.execute() — 發送計畫給 Worker

當呼叫 `df.execute_stream()` 時，最終進入 `DistributedExec::execute()`（`distributed.rs:209-252`）。

它做兩件事 **並行**：

```rust
// distributed.rs:224
let PreparedPlan { plan, join_set } = self.prepare_plan(&context)?;

// 並行 1: 執行計畫（拉資料）
builder.spawn(async move {
    let mut stream = plan.execute(partition, context)?;
    while let Some(msg) = stream.next().await { tx.send(msg).await; }
});

// 並行 2: 發送子計畫給 Worker
builder.spawn(async move {
    for res in join_set.join_all().await { res?; }
});
```

**`prepare_plan()`**（`distributed.rs:89-172`）是核心。它做三件事：

**4a. 查詢可用 Worker**

```rust
let urls = worker_resolver.get_urls()?;   // :93 — 拿到 Worker URL 列表
```

**4b. 遍歷所有 NetworkBoundary 節點，序列化子計畫**

```rust
let prepared = self.plan.transform_up(|plan| {
    let stage = plan.input_stage();
    // 把子計畫編碼成 protobuf
    let bytes = PhysicalPlanNode::try_from_physical_plan(input_plan, &codec)?
        .encode_to_vec();                                    // :126-127
    // ...
```

**4c. 為每個 task 隨機分配 Worker，並 spawn 非同步任務發送計畫**

```rust
    let url = urls[(start_idx + i) % urls.len()].clone();   // :134
    let request = SetPlanRequest {
        plan_proto: bytes.clone(),
        task_count: stage.tasks.len(),
        task_key: Some(TaskKey { query_id, stage_id, task_number }),
    };                                                        // :138-146
    join_set.spawn(async move {
        send_plan_task(ctx, url, request).await?;             // :152-153
    });
```

**`send_plan_task()`**（`distributed.rs:259-280`）：
1. 透過 `ChannelResolver` 取得 gRPC client
2. 將 `SetPlanRequest` 包進 `CoordinatorToWorkerMsg`
3. 呼叫 `client.coordinator_channel()` 送出

---

### Step 5：Worker 接收並快取計畫

Worker 的 `coordinator_channel()` 收到訊息後呼叫 `impl_set_plan()`（`impl_set_plan.rs:46-102`）：

```rust
// :51 取出 TaskKey（query_id + stage_id + task_number）
let key = request.task_key;

// :53-56 在 moka cache 中建立 entry（同一 stage 的多個 partition 共用同一份 plan）
let entry = self.task_data_entries.get_with(key, async { Default::default() }).await;

// :78-81 反序列化 protobuf → ExecutionPlan
let codec = DistributedCodec::new_combined_with_user(session_state.config());
let proto_node = PhysicalPlanNode::try_decode(request.plan_proto.as_ref())?;
let plan = proto_node.try_into_physical_plan(&task_ctx, &codec)?;

// :83-85 執行使用者註冊的 on_plan hooks
for hook in self.hooks.on_plan.iter() { plan = hook(plan); }

// :89-93 封裝成 TaskData（含 plan、task_ctx、partition 計數器）
entry.write(Ok(TaskData { plan, task_ctx, num_partitions_remaining }));
```

此時 Worker **還沒開始計算**，只是把計畫存好，等待 `execute_task` 呼叫。

---

### Step 6：Worker 執行 Task 並串流結果

Coordinator 側的 `NetworkShuffleExec::execute()`（`network_shuffle.rs:227-261`）觸發對每個 input task 的連線。

**連線建立** 在 `WorkerConnectionPool`（`worker_connection_pool.rs:67-96`）→ `WorkerConnection::init()`（`:124-291`）：

```rust
// 構建 ExecuteTaskRequest，指定要執行的 partition 範圍
let request = ExecuteTaskRequest {
    target_partition_start,
    target_partition_end,
    task_key: Some(TaskKey { query_id, stage_id, task_number }),
};                                                           // :161-173

// 建立 per-partition 的 unbounded channel（用於多路複用）
for partition in target_partition_range {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();   // :189
    per_partition_tx.push(tx);
    per_partition_rx.insert(partition, rx);
}

// spawn 背景 task：透過 gRPC 拉資料，按 partition 分發到對應 channel
SpawnedTask::spawn(async move {
    let mut client = channel_resolver.get_worker_client_for_url(&url).await?;
    let mut stream = client.execute_task(request).await?.into_inner();  // :214
    loop {
        let msg = stream.next().await;                        // :226
        let metadata = FlightAppMetadata::decode(msg.app_metadata)?;
        let partition = metadata.partition as usize;          // :258
        per_partition_tx[partition].send(Ok((msg, metadata, reservation)));  // :287
    }
});
```

**Worker 端**收到 `execute_task` 後進入 `impl_execute_task()`（`impl_execute_task.rs:36-169`）：

```rust
// :50-54 等待 plan 就緒（最多等 10 秒，因為 SetPlan 可能還在路上）
let task_data = entry.read(Duration::from_secs(10)).await?;

// :77-86 對每個請求的 partition 呼叫 plan.execute()
for partition in body.target_partition_start..body.target_partition_end {
    let stream = plan.execute(partition as usize, task_ctx.clone())?;
    let stream = build_flight_data_stream(stream, compression)?;    // :88
    streams.push(stream);
}

// :163 合併所有 partition 的串流成一個 gRPC stream
let stream = spawn_select_all(streams, memory_pool, RECORD_BATCH_BUFFER_SIZE);
```

**`build_flight_data_stream()`**（`:172-208`）將 `RecordBatch` 串流轉成 Arrow Flight 格式：
- 使用 `FlightDataEncoderBuilder` 編碼
- 支援 LZ4/ZSTD 壓縮
- 保留 dictionary 不展開（`DictionaryHandling::Resend`）
- 發送前 garbage collect 不再使用的 dictionary values

每個 `FlightData` 都附帶 `FlightAppMetadata`（`:98-134`），包含：
- `partition`：告訴接收端這筆資料屬於哪個 partition
- `created_timestamp_unix_nanos`：用於計算 end-to-end 網路延遲
- 最後一筆訊息附帶 `MetricsCollection`：回傳該 task 的執行指標

---

### Step 7：Worker 之間的資料交換（Shuffle）

**這是最關鍵的部分**。假設 Stage 1 有 3 個 task（t0, t1, t2），Stage 2 有 2 個 task。
Stage 2 的每個 task 需要從 Stage 1 的 **所有 3 個 task** 拉取屬於自己的 partition。

```
Stage 1:  Worker-A(t0)  Worker-B(t1)  Worker-C(t2)
              │              │              │
              │   partition  │   partition  │
              │   by hash    │   by hash    │
              ▼              ▼              ▼
Stage 2:  Worker-X(t0) ◄────────────────────┘
          Worker-Y(t1) ◄────────────────────┘
```

**`NetworkShuffleExec::execute()`**（`network_shuffle.rs:227-261`）：

```rust
// 對 Stage 1 的每個 input task，建立一個 WorkerConnection
for input_task_index in 0..self.input_stage.tasks.len() {
    let worker_connection = self.worker_connections
        .get_or_init_worker_connection(
            &self.input_stage,
            partition_range,         // 只拉取屬於自己的 partition
            input_task_index,
            &context,
        )?;                                                     // :237-242
    let stream = worker_connection.stream_partition(partition);  // :245
    streams.push(stream);
}
// 合併來自所有 input task 的資料
Ok(futures::stream::select_all(streams))                        // :257-260
```

也就是說，每個 Stage 2 的 task（跑在某個 Worker 上）會同時向 Stage 1 的 3 個 Worker 發起
`execute_task` gRPC 呼叫，拉取屬於自己 partition 的資料。

**連線複用**：`WorkerConnection` 對同一個 Worker 只建一個 gRPC stream，
透過 `per_partition_rx` DashMap 在本地做多路複用（`worker_connection_pool.rs:112-121`），
避免每個 partition 都開一個 gRPC stream 的開銷。

---

### Step 8：結果收集回 Coordinator

最頂層的 `NetworkCoalesceExec` 負責把 Stage 2 多個 task 的結果匯集到 Coordinator。

其原理和 `NetworkShuffleExec` 相同（`network_coalesce.rs:184-267`）：Coordinator 向每個
Stage 2 的 Worker 發起 `execute_task`，拉回各自的結果並合併。

最終 `DistributedExec::execute()` 把合併後的串流回傳給使用者：

```rust
let stream = df.execute_stream().await?;
let batches = stream.try_collect::<Vec<_>>().await?;
println!("{}", pretty_format_batches(&batches)?);
```

---

### 全流程圖

```
  Client (Coordinator)                        Worker-A          Worker-B          Worker-C
  ═══════════════════                        ════════          ════════          ════════
  1. SQL → Physical Plan
  2. DistributedPhysicalOptimizerRule
     插入 NetworkShuffle / Coalesce
     切分成 Stage 1 (3 tasks)
              Stage 2 (2 tasks)
  3. DistributedExec.execute()
     ├─ prepare_plan()
     │   ├─ WorkerResolver.get_urls()
     │   │   → [A, B, C]
     │   ├─ 序列化 Stage1 子計畫 ──SetPlan──→ 快取 plan       快取 plan       快取 plan
     │   └─ 序列化 Stage2 子計畫 ──SetPlan──→ 快取 plan       快取 plan
     │
     ├─ plan.execute() 啟動頂層計畫
     │   └─ NetworkCoalesceExec.execute()
     │       ├──── execute_task(Stage2, t0) ──→ Worker-A 開始執行 Stage2/t0
     │       │                                    └─ NetworkShuffleExec.execute()
     │       │                                        ├── execute_task(Stage1, t0) → Worker-A 本地
     │       │                                        ├── execute_task(Stage1, t1) → Worker-B
     │       │                                        └── execute_task(Stage1, t2) → Worker-C
     │       │                                        ← 合併 3 個 Worker 的 partition 資料
     │       │                                    ← FlightData 串流回 Coordinator
     │       │
     │       └──── execute_task(Stage2, t1) ──→ Worker-B 開始執行 Stage2/t1
     │                                            └─ 同上，向 A/B/C 拉 Stage1 資料
     │                                            ← FlightData 串流回 Coordinator
     │
     └─ 合併所有 FlightData → RecordBatch
  4. 回傳結果給使用者
```

---

### 關鍵網路運算元

| 運算元 | 用途 | 類比 |
|--------|------|------|
| `NetworkShuffleExec` | 依 Hash Key 重新分區資料到不同 Worker | Spark 的 ShuffleExchange |
| `NetworkBroadcastExec` | 將小表廣播到所有 Worker | Spark 的 BroadcastExchange |
| `NetworkCoalesceExec` | 合併多個 Worker 的 partition 到單一節點 | 最終結果收集 |

### 關鍵源碼對照表

| 流程步驟 | 函式 | 檔案:行號 |
|----------|------|-----------|
| Worker 啟動 | `Worker::into_worker_server()` | `worker_service.rs:133` |
| gRPC 服務定義 | `impl WorkerService for Worker` | `worker_service.rs:169` |
| 計畫改寫入口 | `DistributedPhysicalOptimizerRule::optimize()` | `distributed_physical_optimizer_rule.rs:43` |
| 插入網路邊界 | `distribute_plan()` | `distributed_physical_optimizer_rule.rs:87` |
| 發送計畫給 Worker | `DistributedExec::prepare_plan()` | `distributed.rs:89` |
| 建立 gRPC 連線發送 | `send_plan_task()` | `distributed.rs:259` |
| Worker 接收計畫 | `Worker::impl_set_plan()` | `impl_set_plan.rs:46` |
| Worker 執行 task | `Worker::impl_execute_task()` | `impl_execute_task.rs:36` |
| RecordBatch → Flight | `build_flight_data_stream()` | `impl_execute_task.rs:172` |
| Worker 間連線 | `WorkerConnection::init()` | `worker_connection_pool.rs:124` |
| Shuffle 拉資料 | `NetworkShuffleExec::execute()` | `network_shuffle.rs:227` |
| 結果收集 | `NetworkCoalesceExec::execute()` | `network_coalesce.rs:184` |
| 頂層執行 | `DistributedExec::execute()` | `distributed.rs:209` |

---

## 7. 關鍵設計原則

### 7.1 Trait-Based 抽象

系統的可擴展性來自幾個核心 trait：

```
WorkerResolver      → 「哪些 Worker 可用？」
ChannelResolver     → 「怎麼連到它們？」
WorkerSessionBuilder → 「Worker 收到計畫後怎麼建立 Session？」
TaskEstimator       → 「這個計畫需要幾個 Task？」
```

### 7.2 Plan-First 的分散式策略

不是在 runtime 做 ad-hoc 的資料搬移，而是在 **physical planning 階段** 就把分散式運算元（Shuffle / Broadcast / Coalesce）插入計畫樹。優點：
- 可以在執行前 `EXPLAIN` 看到完整的分散式計畫
- DataFusion 原有的優化器仍然有效
- 計畫可序列化傳給 Worker

### 7.3 Stage 與 Task

- **Stage**：計畫樹中以 NetworkBoundary 切割出的子樹，是發送給 Worker 的單位。
- **Task**：Stage 內依 partition 拆分出的工作項，一個 Task = 一個 partition range，由一個 Worker 執行。

### 7.4 無狀態 Worker

Worker 本身不保存任何查詢狀態。每次查詢的 Plan 和 Config 都隨請求一起傳遞，因此 Worker 可以水平擴展、隨時加減。

---

## 8. 測試體系

```bash
# 跑全部單元測試 + 整合測試
cargo test --features integration

# 跑 TPC-H 計畫快照測試（驗證計畫結構不意外變動）
cargo test --features tpch --test 'tpch_*'

# 跑 TPC-DS 正確性測試
cargo test --features tpcds --test 'tpcds_*'
```

測試分為三類：

| 類型 | 範例 | 目的 |
|------|------|------|
| 計畫快照 | `tpch_plans_test.rs` | 確保分散式計畫結構沒有非預期變動 |
| 結果正確性 | `tpch_correctness_test.rs` | 分散式執行結果 = 單節點結果 |
| 功能測試 | `join.rs`, `metrics_collection.rs` | 個別功能的正確性 |

---

## 9. 進階閱讀路線

依照你的興趣，選擇不同的深入方向：

### 想了解「分散式計畫怎麼產生的」

1. `docs/how-a-distributed-plan-is-built.md`
2. `src/distributed_planner/distributed_physical_optimizer_rule.rs`
3. `tests/tpch_plans_test.rs`（看 22 條 TPC-H 查詢的計畫長什麼樣）

### 想了解「Worker 內部怎麼運作」

1. `src/worker/worker.proto`（先看 gRPC 介面定義）
2. `src/worker/impl_set_plan.rs`（接收計畫）
3. `src/worker/impl_execute_task.rs`（執行任務）
4. `src/worker/worker_connection_pool.rs`（Worker 間通訊）

### 想了解「怎麼整合到自己的系統」

1. `examples/localhost_worker.rs` + `examples/localhost_run.rs`
2. `src/distributed_ext.rs`（所有可用的 builder 方法）
3. `docs/getting-started.md`

### 想了解「指標與監控」

1. `src/metrics/latency_metric.rs`
2. `src/observability/service.rs`
3. `console/`（TUI 監控介面）

### 想跑基準測試

1. `docs/benchmarks.md`
2. `benchmarks/` 目錄
3. `benchmarks/cdk/`（AWS CDK 自動化叢集）

---

## 附錄：關鍵類型速查表

| 類型 | 位置 | 說明 |
|------|------|------|
| `DistributedExt` | `distributed_ext.rs` | SessionStateBuilder 的分散式擴展 |
| `DistributedPhysicalOptimizerRule` | `distributed_planner/` | 將單節點計畫改寫為分散式計畫 |
| `Worker` | `worker/` | gRPC Worker 服務 |
| `WorkerResolver` | `networking/worker_resolver.rs` | 回傳可用 Worker URL 列表 |
| `ChannelResolver` | `networking/channel_resolver.rs` | 將 URL 轉為 gRPC 連線 |
| `Stage` | `stage.rs` | 分散式執行的工作單元 |
| `ExecutionTask` | `stage.rs` | 分配到 Worker 的具體任務 |
| `NetworkShuffleExec` | `execution_plans/network_shuffle.rs` | 跨 Worker 資料 Shuffle |
| `NetworkBroadcastExec` | `execution_plans/network_broadcast.rs` | 跨 Worker 資料廣播 |
| `NetworkCoalesceExec` | `execution_plans/network_coalesce.rs` | 合併多 Worker 結果 |
| `DistributedExec` | `execution_plans/distributed.rs` | 協調分散式執行的根節點 |
| `ObservabilityService` | `observability/service.rs` | 即時監控 gRPC 服務 |
