# Worker 模組深度解析

> `src/worker/` 目錄是整個分散式系統的 **執行端**。本文件逐一拆解每個檔案的職責與彼此的關係。

---

## 目錄結構

```
src/worker/
├── mod.rs                      # 模組宣告與公開 API
├── worker_service.rs           # Worker 結構體 + gRPC trait 實作
├── impl_set_plan.rs            # 處理「接收計畫」的 RPC
├── impl_execute_task.rs        # 處理「執行任務」的 RPC
├── worker_connection_pool.rs   # Worker 向其他 Worker 拉資料的連線池
├── single_write_multi_read.rs  # 一寫多讀的同步原語
├── spawn_select_all.rs         # 合併多個串流 + 記憶體追蹤
├── session_builder.rs          # 自訂 Worker Session 的介面
├── worker.proto                # gRPC 服務定義（protobuf）
├── generated/                  # protobuf 自動產生的 Rust 程式碼
│   ├── mod.rs
│   └── worker.rs
├── gen/
│   └── src/main.rs             # protobuf 編譯腳本
└── test_utils/
    └── memory_worker.rs        # 測試用的 in-memory Worker
```

---

## 檔案間的依賴關係

```
                 ┌──────────────┐
                 │   mod.rs     │  公開 API 出口
                 └──────┬───────┘
          ┌─────────────┼─────────────────────┐
          ▼             ▼                     ▼
  ┌───────────────┐ ┌──────────────┐  ┌───────────────────┐
  │worker_service │ │session_builder│  │worker_connection  │
  │    .rs        │ │    .rs       │  │    _pool.rs       │
  │(Worker struct)│ │(trait 定義)   │  │(拉資料用)          │
  └──┬────────┬───┘ └──────────────┘  └───────────────────┘
     │        │                              ▲
     ▼        ▼                              │
┌─────────┐ ┌──────────────┐          NetworkShuffleExec
│impl_set │ │impl_execute  │          NetworkBroadcastExec
│_plan.rs │ │_task.rs      │          NetworkCoalesceExec
└─────────┘ └──────┬───────┘          （這些 ExecutionPlan 用它來連 Worker）
                   │
                   ▼
          ┌─────────────────┐     ┌────────────────────────┐
          │spawn_select_all │     │single_write_multi_read │
          │     .rs         │     │       .rs              │
          │(合併串流)        │     │(一寫多讀同步)            │
          └─────────────────┘     └────────────────────────┘
```

---

## 1. worker.proto — 一切的起點

先看 gRPC 介面定義，再看實作：

```protobuf
service WorkerService {
  // Coordinator → Worker：傳送序列化的執行計畫
  rpc CoordinatorChannel(stream CoordinatorToWorkerMsg)
      returns (stream WorkerToCoordinatorMsg);

  // Coordinator/Worker → Worker：執行指定 partition 並串流結果
  rpc ExecuteTask(ExecuteTaskRequest)
      returns (stream FlightData);
}
```

### 核心訊息

| 訊息 | 用途 |
|------|------|
| `SetPlanRequest` | 含 `plan_proto`（序列化的執行計畫）、`task_count`、`TaskKey` |
| `ExecuteTaskRequest` | 含 `TaskKey` + `target_partition_start/end`（要執行哪些 partition） |
| `TaskKey` | `query_id + stage_id + task_number`，全域唯一識別一個 task |
| `FlightAppMetadata` | 附在每筆 `FlightData` 上：`partition` 編號 + 時間戳 + 最後一筆帶 metrics |

### 為什麼是兩個 RPC？

**SetPlan 和 ExecuteTask 是分開的**，因為同一份 plan 可能被多個 partition 請求重複使用。
先 SetPlan 一次，後面可以多次 ExecuteTask（不同 partition range）。

---

## 2. worker_service.rs — Worker 結構體

```rust
// :34-43
pub struct Worker {
    runtime: Arc<RuntimeEnv>,
    task_data_entries: Arc<Cache<TaskKey, Arc<SingleWriteMultiRead<ResultTaskData>>>>,
    session_builder: Arc<dyn WorkerSessionBuilder + Send + Sync>,
    hooks: WorkerHooks,
    max_message_size: Option<usize>,
}
```

### 各欄位說明

| 欄位 | 類型 | 說明 |
|------|------|------|
| `runtime` | `Arc<RuntimeEnv>` | DataFusion 的執行環境（記憶體池、磁碟管理等） |
| `task_data_entries` | `Cache<TaskKey, ...>` | moka TTL cache（60 秒），存放已接收的計畫 |
| `session_builder` | trait object | 控制 Worker 收到計畫後如何建立 SessionState |
| `hooks` | `WorkerHooks` | `on_plan` 回呼列表，可在計畫反序列化後做變換 |
| `max_message_size` | `Option<usize>` | FlightData 訊息大小上限，預設 `usize::MAX` |

### 關鍵方法

```rust
// :133-137 — 轉成 tonic gRPC server
pub fn into_worker_server(self) -> WorkerServiceServer<Self> {
    WorkerServiceServer::new(self)
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX)
}
```

### gRPC trait 實作（:169-199）

```rust
impl WorkerService for Worker {
    // 接收計畫
    async fn coordinator_channel(&self, request) {
        // 取出 SetPlanRequest，呼叫 self.impl_set_plan()
    }

    // 執行任務
    async fn execute_task(&self, request) {
        self.impl_execute_task(request).await
    }
}
```

**設計思路**：gRPC trait 只做分派，實際邏輯放在 `impl_set_plan.rs` 和 `impl_execute_task.rs`，
讓每個 RPC 的實作可以獨立在不同檔案中開發。

---

## 3. impl_set_plan.rs — 接收並快取計畫

### TaskData 結構體（:16-30）

```rust
pub struct TaskData {
    task_ctx: Arc<TaskContext>,               // 共用的 task context
    plan: Arc<dyn ExecutionPlan>,             // 要執行的計畫
    num_partitions_remaining: Arc<AtomicUsize>, // 還有幾個 partition 沒執行
}
```

`num_partitions_remaining` 用來追蹤清理時機：當所有 partition 都執行完，就從 cache 中移除。

### impl_set_plan() 流程（:46-102）

```
SetPlanRequest 進來
      │
      ▼
  取出 TaskKey（query_id + stage_id + task_number）
      │
      ▼
  在 moka cache 建立 entry
  （同一 TaskKey 只寫一次，用 SingleWriteMultiRead 保證）
      │
      ▼
  建立 SessionConfig
  ├─ 注入 DistributedTaskContext（task_index, task_count）
  └─ 從 gRPC headers 還原分散式設定
      │
      ▼
  呼叫 session_builder.build_session_state()
  （使用者可在這裡加 UDF、自訂 codec 等）
      │
      ▼
  反序列化 protobuf → ExecutionPlan
  ├─ PhysicalPlanNode::try_decode(plan_proto)
  └─ proto_node.try_into_physical_plan(&task_ctx, &codec)
      │
      ▼
  套用 on_plan hooks（使用者註冊的計畫變換）
      │
      ▼
  封裝成 TaskData，寫入 cache
```

---

## 4. impl_execute_task.rs — 執行任務並串流結果

這是 Worker 最核心的檔案。

### impl_execute_task() 流程（:36-169）

```
ExecuteTaskRequest 進來（含 TaskKey + partition 範圍）
      │
      ▼
  從 cache 讀取 TaskData
  （如果 SetPlan 還沒到，最多等 10 秒）   ← SingleWriteMultiRead.read()
      │
      ▼
  對每個請求的 partition 呼叫 plan.execute()
  ├─ partition 0 → stream_0
  ├─ partition 1 → stream_1
  └─ partition N → stream_N
      │
      ▼
  每個 stream 包裝成 FlightData
  ├─ build_flight_data_stream()（:172-208）
  │   ├─ FlightDataEncoder 編碼 RecordBatch
  │   ├─ 可選壓縮（LZ4 / ZSTD / none）
  │   ├─ Dictionary 保留不展開（DictionaryHandling::Resend）
  │   └─ 發送前 garbage collect 不再引用的 dictionary values
  │
  └─ 附加 FlightAppMetadata（:98-134）
      ├─ partition 編號（讓接收端知道這筆資料屬於哪個 partition）
      ├─ 時間戳（用於計算端對端延遲）
      └─ 最後一筆訊息附帶 MetricsCollection
      │
      ▼
  合併所有 partition 的 stream 成一個 gRPC stream
  └─ spawn_select_all(streams)（:163）
      │
      ▼
  回傳給呼叫端
```

### 清理機制（:112-156）

```rust
// 每個 partition stream 結束時
if num_partitions_remaining.fetch_sub(1) == 1 {
    // 這是最後一個 partition → 清理 cache entry
    task_data_entries.invalidate(&key).await;
    // 如果開啟 metrics，在最後一筆 FlightData 帶回指標
    flight_data.content = Some(collect_and_create_metrics_flight_data(...));
}
```

如果 stream 被提前 drop（例如 `LIMIT` 查詢），`on_drop_stream` 回呼也會做同樣的清理。

---

## 5. worker_connection_pool.rs — Worker 向其他 Worker 拉資料

**這個檔案不是給「被呼叫的 Worker」用的，而是給「需要從其他 Worker 拉資料的 Worker」用的。**

例如 Stage 2 的 Worker 執行 `NetworkShuffleExec` 時，需要向 Stage 1 的多個 Worker 拉取資料。

### WorkerConnectionPool（:45-98）

```rust
pub struct WorkerConnectionPool {
    connections: Vec<OnceLock<Result<WorkerConnection, ...>>>,  // 每個 input task 一個 slot
    metrics: ExecutionPlanMetricsSet,
}
```

`get_or_init_worker_connection()` 延遲初始化：第一次呼叫時才建立連線。

### WorkerConnection（:112-350）— 核心設計

```
                     gRPC stream（一個 TCP 連線）
                            │
                  ┌─────────┴──────────┐
                  │  background task   │   ← spawn 一個 tokio task
                  │  持續 poll stream   │
                  │                    │
                  │  每收到一筆 FlightData：
                  │  1. 解析 FlightAppMetadata
                  │  2. 看 partition 編號
                  │  3. 丟到對應的 channel
                  └──┬─────┬─────┬─────┘
                     │     │     │
                     ▼     ▼     ▼
              partition  partition  partition
              rx[0]      rx[1]      rx[2]      ← unbounded channel
                     │     │     │
                     ▼     ▼     ▼
              stream_partition(0)  stream_partition(1)  stream_partition(2)
              （上層 ExecutionPlan 呼叫）
```

**為什麼這樣設計？**

> 不是每個 partition 開一個 gRPC stream，而是 **一個 gRPC stream 傳所有 partition 的資料**，
> 在本地用 `DashMap<usize, UnboundedReceiver>` 做多路復用。
>
> 好處：減少 gRPC 連線數、避免每次都重傳序列化的計畫。

### init() 的背景 task（:206-291）

```rust
SpawnedTask::spawn(async move {
    // 1. 透過 ChannelResolver 取得 gRPC client
    let mut client = channel_resolver.get_worker_client_for_url(&url).await?;

    // 2. 呼叫 execute_task RPC
    let mut stream = client.execute_task(request).await?.into_inner();

    // 3. 持續接收資料
    loop {
        let msg = stream.next().await;

        // 4. 解析 metadata，得知 partition 編號
        let metadata = FlightAppMetadata::decode(msg.app_metadata)?;
        let partition = metadata.partition as usize;

        // 5. 追蹤記憶體使用量
        reservation.grow(msg.encoded_len());

        // 6. 分發到對應 partition 的 channel
        per_partition_tx[partition].send(Ok((msg, metadata, reservation)));
    }
});
```

### stream_partition()（:315-350）

上層 `NetworkShuffleExec` 呼叫此方法取得特定 partition 的串流：

```rust
pub fn stream_partition(&self, partition: usize, on_metadata: F) -> Result<impl Stream> {
    let rx = self.per_partition_rx.remove(&partition)?;  // 取走 receiver
    let stream = UnboundedReceiverStream::new(rx)
        .map(|(flight_data, metadata, reservation)| {
            on_metadata(metadata);           // 提取 metrics 等
            drop(reservation);               // 釋放記憶體配額
            Ok(flight_data)
        })
        .decode_flight_data();               // FlightData → RecordBatch
    Ok(stream)
}
```

### 指標追蹤

`init()` 內建豐富的指標（:133-157）：

| 指標 | 說明 |
|------|------|
| `max_mem_used` | 緩衝區最大記憶體使用量 |
| `bytes_transferred` | 傳輸的總位元組數 |
| `network_latency_min/max/p50/p95` | 端對端網路延遲分布 |
| `network_latency_first` | 第一筆資料的延遲 |
| `elapsed_compute` | CPU 花在 poll + 解碼的時間 |

---

## 6. single_write_multi_read.rs — 一寫多讀同步原語

```rust
pub struct SingleWriteMultiRead<T: Clone> {
    tx: watch::Sender<Option<T>>,
    rx: watch::Receiver<Option<T>>,
}
```

**用途**：SetPlan 寫一次，多個 ExecuteTask 可以同時讀。

| 方法 | 說明 |
|------|------|
| `write(value)` | 寫入值（只能寫一次，第二次回傳 `AlreadyWritten` 錯誤） |
| `read(timeout)` | 非同步等待值被寫入（最多等 `timeout`），支援多個 reader 同時等 |
| `read_now()` | 非阻塞讀取，值還沒寫入就回傳 `None` |

**為什麼需要它？**

`SetPlan` 和 `ExecuteTask` 是兩個獨立的 gRPC 呼叫，可能幾乎同時到達。
`ExecuteTask` 需要等 plan 準備好才能執行。`SingleWriteMultiRead` 用 tokio `watch` channel
優雅地處理這個時序問題。

---

## 7. spawn_select_all.rs — 合併串流 + 記憶體追蹤

```rust
pub fn spawn_select_all<T>(
    streams: Vec<impl Stream<Item = T>>,
    memory_pool: Arc<dyn MemoryPool>,
    buffer_size: usize,                    // 預設 2
) -> impl Stream<Item = T>
```

**做什麼**：把多個 partition 的 stream 合併成一個。

**為什麼不直接用 `futures::stream::select_all`？**

1. **記憶體追蹤**：每筆 buffered 的訊息都在 `MemoryPool` 中登記，避免 OOM。
2. **背壓控制**：用 bounded channel（buffer_size=2），如果消費端慢了，生產端會暫停。
3. **每個 stream 一個 tokio task**：平行 poll，不會因為一個 stream 卡住而影響其他。

---

## 8. session_builder.rs — 自訂 Worker Session

```rust
pub trait WorkerSessionBuilder: Debug {
    async fn build_session_state(
        &self,
        ctx: WorkerQueryContext,
    ) -> Result<SessionState, DataFusionError>;
}

pub struct WorkerQueryContext {
    pub builder: SessionStateBuilder,   // 預設好的 builder
    pub headers: HeaderMap,              // 來自 gRPC 的 HTTP headers
}
```

**用途**：讓使用者控制 Worker 收到計畫後如何建立 SessionState。

常見用法：
- 註冊自訂 UDF/UDAF
- 加入自訂的 PhysicalExtensionCodec
- 根據 HTTP headers 做認證或多租戶隔離
- 設定自訂的 RuntimeEnv

```rust
// 範例：加入自訂 UDF
let worker = Worker::from_session_builder(|ctx: WorkerQueryContext| async move {
    let state = ctx.builder
        .with_scalar_functions(vec![my_udf()])
        .build();
    Ok(state)
});
```

### DefaultSessionBuilder（:66-77）

什麼都不做，直接 `builder.build()`。

### MappedWorkerSessionBuilder（:94-159）

支援鏈式組合：

```rust
DefaultSessionBuilder
    .map(|ctx| {
        let state = ctx.builder.with_scalar_functions(vec![...]).build();
        Ok(state)
    })
```

---

## 9. gen/src/main.rs — Protobuf 編譯腳本

```rust
fn main() {
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .extern_path(".arrow.flight", "::arrow_flight")  // 複用 arrow-flight 的型別
        .compile_protos(&["src/worker/worker.proto"], &["src/worker/"])
}
```

把 `worker.proto` 編譯成 `generated/worker.rs`。外部型別 `FlightData` 和 `FlightDescriptor`
直接映射到 `arrow_flight` crate，不重複生成。

---

## 10. test_utils/memory_worker.rs — 測試用 Worker

在測試中建立一個不需要網路的 Worker：

```rust
let worker = MemoryWorker::new(task_index)
    .add_batch(0, batch_0)       // partition 0 的資料
    .add_batch(1, batch_1)       // partition 1 的資料
    .into_channel()              // 回傳 BoxCloneSyncChannel
    .await;
```

`into_channel()` 內部：
1. 建立 `Worker` 實例
2. 用 `MemorySourceConfig` 把 `Vec<RecordBatch>` 包成 DataFusion 的資料源
3. 直接把 `TaskData` 寫入 cache（跳過 SetPlan 流程）
4. 在 tokio duplex 上啟動 gRPC server
5. 回傳 client 端的 channel

---

## 整體流程：一個 Worker 的一生

```
                    ┌─────────────────────┐
                    │  Server::builder()  │
                    │  .add_service(      │
                    │    Worker::default() │
                    │    .into_worker_    │
                    │     server()        │
                    │  )                  │
                    │  .serve(addr)       │
                    └────────┬────────────┘
                             │ 啟動，等待連線
                             ▼
               ┌─────────────────────────────┐
               │  收到 CoordinatorChannel    │
               │  → impl_set_plan()          │
               │    1. 反序列化 plan          │
               │    2. 建立 SessionState     │
               │    3. 存入 cache            │
               └─────────────┬───────────────┘
                             │ plan 已就緒
                             ▼
               ┌─────────────────────────────┐
               │  收到 ExecuteTask           │
               │  → impl_execute_task()      │
               │    1. 從 cache 讀取 plan    │
               │    2. 對每個 partition       │
               │       呼叫 plan.execute()   │
               │    3. 編碼成 FlightData     │
               │    4. 串流回 caller         │
               └─────────────┬───────────────┘
                             │
            ┌────────────────┼────────────────┐
            │ 如果 plan 中有  │                │
            │ NetworkShuffle │                │
            │ 或 Broadcast   │                │
            ▼                ▼                ▼
   ┌──────────────┐ ┌──────────────┐ ┌──────────────┐
   │ 向 Worker-A  │ │ 向 Worker-B  │ │ 向 Worker-C  │
   │ 拉取資料     │ │ 拉取資料     │ │ 拉取資料     │
   │（透過        │ │（透過        │ │（透過        │
   │ WorkerConn-  │ │ WorkerConn-  │ │ WorkerConn-  │
   │ ectionPool） │ │ ectionPool） │ │ ectionPool） │
   └──────────────┘ └──────────────┘ └──────────────┘
```

---

## FAQ

### Q: `task_data_entries` 的 TTL 60 秒會不會太短？

對正常查詢來說夠了。TTL 是 **idle** 計時（`time_to_idle`），只要有人在讀就不會過期。
60 秒主要是防止 coordinator 掛了、plan 永遠沒被消費的情況。

### Q: 為什麼 `max_message_size` 預設 `usize::MAX`？

Worker 之間是受信任的內部通訊，不需要防 DoS。設成無限可以避免 RecordBatch
被切成多個 FlightData 訊息，減少序列化開銷。

### Q: 為什麼 `SetPlan` 和 `ExecuteTask` 是分開的 RPC？

同一個 stage 的多個 partition 共用同一份 plan。SetPlan 一次，後續可以
多次 ExecuteTask（不同的 `target_partition_start/end`），避免重複傳輸計畫。
