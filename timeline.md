根據 debug_plan.txt 的實際事件順序，配合源碼邏輯，畫出完整時間序列：

  時間 ──────────────────────────────────────────────────────────────────────────►

   ═══════════════════════════════════════════════════════════════════════════════
   ▎ Phase 1: Coordinator 建構分散式計畫 (Steps 0-5)                                ▎
   ═══════════════════════════════════════════════════════════════════════════════
    localhost_run (Client / Coordinator)
    ┌─────────────────────────────────────────────────────────────────────────┐
    │ Step 0: 原始計畫 (DataFusion 產生, target_partitions=12)               │
    │   ProjectionExec                                                       │
    │     SortPreservingMergeExec                                            │
    │       SortExec                                                         │
    │         AggregateExec(Final) ← Hash(12)                                │
    │           RepartitionExec Hash(12)                                     │
    │             AggregateExec(Partial)                                     │
    │               DataSourceExec (3 files)                                 │
    │                                                                        │
    │ Step 1: insert_broadcast_execs → 沒變 (不是 JOIN)                      │
    │                                                                        │
    │ Step 2: annotate_plan → 標註 task_count                                │
    │   Coordinator 層: Maximum(1)                                           │
    │   Stage 2 層:     Desired(3)   ← 3 workers                            │
    │   Stage 1 層:     Desired(3)   ← 3 workers                            │
    │                                                                        │
    │ Step 3: distribute_plan → 插入 network boundaries                      │
    │   • NetworkCoalesceExec(Stage 2): 36 output partitions (12×3)          │
    │   • NetworkShuffleExec(Stage 1):  12 output partitions                 │
    │   • RepartitionExec 被放大: Hash(12) → Hash(36) = 12×3tasks            │
    │   • 插入 PartitionIsolatorExec: 每個 task 讀 1 個 file                 │
    │                                                                        │
    │ Step 4: batch_coalescing → 沒變 (shuffle_batch_size <= batch_size)     │
    │                                                                        │
    │ Step 5: 包上 DistributedExec                                           │
    └─────────────────────────────────────────────────────────────────────────┘

   ═══════════════════════════════════════════════════════════════════════════════
   ▎ Phase 2: prepare_plan — 灑計畫給 Workers (transform_up: 先下後上)         ▎
   ═══════════════════════════════════════════════════════════════════════════════

    Coordinator                     Worker A (8080)  Worker B (8081)  Worker C (8082)
        │                               │                │                │
        │  transform_up 先遇到 Stage 1 (NetworkShuffleExec)                │
        │  序列化 Stage 1 子計畫, spawn 3 個 async 送出:                    │
        │                               │                │                │
        ├──── SetPlan(Stage1, task=0) ──►│                │                │
        ├──── SetPlan(Stage1, task=1) ───────────────────►│                │
        ├──── SetPlan(Stage1, task=2) ────────────────────────────────────►│
        │                               │                │                │
        │  再遇到 Stage 2 (NetworkCoalesceExec)                            │
        │  序列化 Stage 2 子計畫, spawn 3 個 async 送出:                    │
        │                               │                │                │
        ├──── SetPlan(Stage2, task=0) ──►│                │                │
        ├──── SetPlan(Stage2, task=1) ───────────────────►│                │
        ├──── SetPlan(Stage2, task=2) ────────────────────────────────────►│
        │                               │                │                │
        │  拔掉 network boundary 的子計畫 (stage.plan = None)              │
        │  Coordinator 自己的計畫變成:                                      │
        │    ProjectionExec                                                │
        │      SortPreservingMergeExec                                     │
        │        NetworkCoalesceExec (沒有 children 了)   ← L63-65        │
        │                               │                │                │

    (debug_plan.txt 實際收到順序，因為是 async，順序交錯)

        │                          L67: recv Stage2 t=0   │                │
        │                               │           L73: recv Stage1 t=2  │ ← 注意先到的
        │                               │                │                │

   ═══════════════════════════════════════════════════════════════════════════════
   ▎ Phase 3: 執行！ Coordinator 拉 Stage 2, Stage 2 拉 Stage 1               ▎
   ═══════════════════════════════════════════════════════════════════════════════

    Coordinator                     Worker A (8080)  Worker B (8081)  Worker C (8082)
        │                               │                │                │
        │ plan.execute(partition=0)      │                │                │
        │ = ProjectionExec.execute()     │                │                │
        │   = SortPreservingMerge.execute()               │                │
        │     = NetworkCoalesceExec.execute()              │                │
        │                               │                │                │
        │  需要從 Stage2 的 3 個 task 拉資料                               │
        │  每個 task 有 12 partitions → 共 36 streams                      │
        │                               │                │                │
        ├── gRPC ExecuteTask ───────────►│                │                │
        │   (Stage2,t=0,p=0..12)        │                │                │
        ├── gRPC ExecuteTask ────────────────────────────►│                │
        │   (Stage2,t=1,p=0..12)        │                │                │
        ├── gRPC ExecuteTask ─────────────────────────────────────────────►│
        │   (Stage2,t=2,p=0..12)        │                │                │
        │                               │                │                │
        │                    ┌──────────┴──────────┐     │                │
        │                    │ L79: exe Stage2 t=0 │     │                │
        │                    │ p=0..12 (12個part)  │     │                │
        │                    │                     │     │                │
        │                    │ 執行:               │     │                │
        │                    │  SortExec           │     │                │
        │                    │   ProjectionExec    │     │                │
        │                    │    Agg(Final) p0-11 │     │                │
        │                    │     ↓               │     │                │
        │                    │  NetworkShuffleExec │     │                │
        │                    │  .execute()         │     │                │
        │                    │                     │     │                │
        │                    │  offset = 12 × 0 = 0│     │                │
        │                    │  要 partition 0..11  │     │                │
        │                    │  從所有 Stage1 task拉│     │                │
        │                    └──────────┬──────────┘     │                │
        │                               │                │                │
        │              ┌────────────────┤                │                │
        │              │                │                │                │
        │    同理 Worker B 跑 Stage2 t=1                 │                │
        │    offset = 12 × 1 = 12                        │                │
        │    要 partition 12..23                          │                │
        │              │                │                │                │
        │              │       同理 Worker C 跑 Stage2 t=2                │
        │              │       offset = 12 × 2 = 24                      │
        │              │       要 partition 24..35                        │
        │              │                │                │                │

    ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─

    Stage 2 的 3 個 task 各自透過 NetworkShuffleExec 去拉 Stage 1:

     Stage2 t=0                    Stage2 t=1                    Stage2 t=2
     要 hash bucket 0-11           要 hash bucket 12-23          要 hash bucket 24-35
         │                             │                             │
         ├─►Stage1 t=0 (p 0-11)       ├─►Stage1 t=0 (p12-23)       ├─►Stage1 t=0 (p24-35)
         ├─►Stage1 t=1 (p 0-11)       ├─►Stage1 t=1 (p12-23)       ├─►Stage1 t=1 (p24-35)
         └─►Stage1 t=2 (p 0-11)       └─►Stage1 t=2 (p12-23)       └─►Stage1 t=2 (p24-35)

    Stage 1 每個 task 被呼叫 3 次（被 3 個 Stage 2 consumer 拉）:

    Stage1 t=0 (Worker A):          Stage1 t=1 (Worker B):         Stage1 t=2 (Worker C):
    ┌─────────────────────┐         ┌─────────────────────┐        ┌─────────────────────┐
    │ RepartitionExec     │         │ RepartitionExec     │        │ RepartitionExec     │
    │   Hash(36)          │         │   Hash(36)          │        │   Hash(36)          │
    │ AggregateExec       │         │ AggregateExec       │        │ AggregateExec       │
    │   (Partial)         │         │   (Partial)         │        │   (Partial)         │
    │ PartitionIsolator   │         │ PartitionIsolator   │        │ PartitionIsolator   │
    │   t0:[p0,__,__]     │         │   t1:[__,p0,__]     │        │   t2:[__,__,p0]     │
    │ DataSourceExec      │         │ DataSourceExec      │        │ DataSourceExec      │
    │   → file-0.parquet  │         │   → file-1.parquet  │        │   → file-2.parquet  │
    └─────────────────────┘         └─────────────────────┘        └─────────────────────┘
         │                               │                              │
         ├── exe p 0-11  (L121)          ├── exe p 0-11  (L133)        ├── exe p 0-11  (L85)
         ├── exe p12-23  (L151)          ├── exe p12-23  (L157)        ├── exe p12-23  (L169)
         └── exe p24-35  (L145)          └── exe p24-35  (L139)        └── exe p24-35  (L163)




整個生命週期：
  時間 ──────────────────────────────────────────────────────────────────►
   ① 建構計畫時 (distribute_plan)
   ════════════════════════════════════════════

     NetworkCoalesceExec::try_new(input, query_id, num, task_count=1, input_task_count=3)
                                                            ↓
                                                input_stage: Stage {
                                                  query_id: "abc-123",
                                                  num: 2,
                                                  plan: Some(SortExec → ...),     ← 有子計畫
                                                  tasks: [
                                                    ExecutionTask { url: None },   ← 還不知道 worker
                                                    ExecutionTask { url: None },
                                                    ExecutionTask { url: None },
                                                  ],
                                                }

     NetworkShuffleExec 也是同理，Stage 1 的 tasks 也全是 url: None


   ② prepare_plan() — distributed.rs:109  transform_up 遍歷 network boundaries
   ════════════════════════════════════════════

     對每個 NetworkBoundary（先 Stage 1 再 Stage 2）：

     a) 隨機選起始 worker:
        start_idx = rand(0..3)     // distributed.rs:121

     b) 每個 task 分配一個 URL (round-robin):
        task 0 → urls[(start_idx + 0) % 3] → e.g. http://localhost:8081
        task 1 → urls[(start_idx + 1) % 3] → e.g. http://localhost:8082
        task 2 → urls[(start_idx + 2) % 3] → e.g. http://localhost:8080

     c) 序列化子計畫，spawn async 送給各 worker:
        send_plan_task(ctx, url, SetPlanRequest { plan_proto, task_key, task_count })

     d) 替換 stage，拔掉子計畫但保留 tasks+URL:    // distributed.rs:161-166
        plan.with_input_stage(Stage {
            query_id,
            num: 2,
            plan: None,              ← 子計畫拔掉了！
            tasks: [                 ← URL 保留！
              ExecutionTask { url: Some("http://localhost:8081") },
              ExecutionTask { url: Some("http://localhost:8082") },
              ExecutionTask { url: Some("http://localhost:8080") },
            ],
        })


   ③ execute 時 — Coordinator 要拉資料
   ════════════════════════════════════════════

     NetworkCoalesceExec.execute(partition=5)       // network_coalesce.rs:184

     a) 算出要找哪個 input task:
        partitions_per_task = 36 / 3 = 12          // L198-209
        input_task_offset = 5 / 12 = 0             // L221
        target_partition = 5 % 12 = 5              // L222
        target_task = group.start_task + 0 = 0     // L242

     b) 建立 gRPC 連線，從 Stage 讀 URL:
        worker_connection_pool.rs:175-180:

        let task = input_stage.tasks[target_task];   // tasks[0]
        let url = task.url;                           // "http://localhost:8081" ← 就是這裡！

     c) 發送 ExecuteTaskRequest:                     // worker_connection_pool.rs:164-172
        ExecuteTaskRequest {
            target_partition_start: 0,
            target_partition_end: 12,
            task_key: TaskKey {
                query_id: "abc-123",
                stage_id: 2,
                task_number: 0,    // = target_task
            },
        }

     d) Worker 收到後，用 (query_id, stage_id, task_number) 查出之前
        SetPlan 存好的計畫，執行 partition 0..12 回傳 stream

  一句話總結：

  prepare_plan() 做了兩件事放在同一個 Stage struct 裡：
  1. 送計畫 → send_plan_task() 把子計畫送給 worker，然後把 stage.plan 設成 None
  2. 記 URL → stage.tasks[i].url = Some(worker_url) 留在 NetworkCoalesceExec/ShuffleExec 裡面

  execute 時，NetworkCoalesceExec 讀自己的 input_stage.tasks[target_task].url，就知道該連哪個 worker。Worker 那邊用 (query_id, stage_id, task_number) 三元組找到之前收到的計畫來執行。