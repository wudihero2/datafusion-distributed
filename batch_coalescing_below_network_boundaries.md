# batch_coalescing_below_network_boundaries 解析

> `src/distributed_planner/batch_coalescing_below_network_boundaries.rs`
> 是 `DistributedPhysicalOptimizerRule::optimize()` 的 **第四步**。
> 它在每個網路邊界下方插入 `CoalesceBatchesExec`，讓跨網路傳輸的 batch 更大、更少。

---

## 為什麼需要這一步？

DataFusion 在本地計算時，RecordBatch 的大小由 `datafusion.execution.batch_size` 控制（預設 8192 行）。
但在分散式場景中，**跨網路傳輸** 的成本遠高於本地操作：

```
沒有 CoalesceBatches 的情況：

  Worker-A                              Worker-B
  ┌──────────┐                         ┌──────────┐
  │ batch(100行)──── gRPC ────────────→│          │
  │ batch(50行) ──── gRPC ────────────→│          │
  │ batch(200行)──── gRPC ────────────→│          │
  │ batch(30行) ──── gRPC ────────────→│          │
  │    ...         很多小 batch         │          │
  └──────────┘                         └──────────┘

  每個 batch 都是一次序列化 + 一次 Flight 訊息
  overhead 很大！
```

```
有 CoalesceBatches 的情況：

  Worker-A                              Worker-B
  ┌──────────────────┐                 ┌──────────┐
  │ CoalesceBatchesExec                │          │
  │   把小 batch 合併成大 batch         │          │
  │                                    │          │
  │ batch(8000行)──── gRPC ──────────→│          │
  │ batch(8000行)──── gRPC ──────────→│          │
  │    ...         少量大 batch         │          │
  └──────────────────┘                 └──────────┘

  更少的序列化次數 + 更少的 Flight 訊息
  效率大幅提升！
```

---

## 什麼是 CoalesceBatchesExec？

它是 DataFusion **原生**的節點（不是本 crate 新增的）。功能很簡單：

> 把多個小 RecordBatch 合併成一個大 RecordBatch，直到達到 `target_batch_size`。

```
輸入：batch(100行), batch(50行), batch(200行), batch(30行)
                    │
                    ▼
          CoalesceBatchesExec
          target_batch_size = 8192
                    │
                    ▼
輸出：batch(380行)   ← 四個小 batch 合併成一個
```

---

## 函式邏輯（:13-57）

```rust
pub fn batch_coalescing_below_network_boundaries(
    plan: Arc<dyn ExecutionPlan>,
    cfg: &ConfigOptions,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError>
```

### 步驟 1：判斷是否需要介入（:23-25）

```rust
if d_cfg.shuffle_batch_size <= cfg.execution.batch_size {
    return Ok(plan);  // 不需要做任何事
}
```

如果 `shuffle_batch_size`（跨網路的 batch 大小）<= 正常的 `batch_size`，
那 DataFusion 原本產生的 batch 已經夠大了，不需要額外合併。

**只有當 `shuffle_batch_size > batch_size` 時才會介入**。

### 步驟 2：遍歷計畫，在每個 network boundary 下方處理（:27-54）

```rust
plan.transform_up(|plan| {
    // 只處理 network boundary 節點
    if !plan.is_network_boundary() {
        return Ok(Transformed::no(plan));
    }

    let input = plan.children()[0];

    if 已經有 CoalesceBatchesExec {
        if batch_size 正確 {
            // 不動
        } else {
            // 換成正確 batch_size 的 CoalesceBatchesExec
        }
    } else {
        // 沒有 → 插入一個
    }
})
```

三種情況：

| 情況 | 處理 |
|------|------|
| boundary 下方已有 CoalesceBatchesExec，且 batch_size 正確 | 不動 |
| boundary 下方已有 CoalesceBatchesExec，但 batch_size 不對 | 替換成正確的 |
| boundary 下方沒有 CoalesceBatchesExec | 插入一個 |

---

## 範例

### 設定 batch_size=100, shuffle_batch_size=101

```
處理前：

NetworkShuffleExec (Stage 1)
  └─ RepartitionExec(Hash)
       └─ AggregateExec(Partial)
            └─ DataSourceExec


處理後：

NetworkShuffleExec (Stage 1)
  └─ CoalesceBatchesExec: target_batch_size=101    ← 新插入！
       └─ RepartitionExec(Hash)
            └─ AggregateExec(Partial)
                 └─ DataSourceExec
```

**效果**：RepartitionExec 可能產生很多小 batch（因為 hash 打散），
CoalesceBatchesExec 把它們合併成至少 101 行的大 batch 再傳過網路。

### 設定 batch_size=100, shuffle_batch_size=100

```
shuffle_batch_size (100) <= batch_size (100)
→ 直接 return，不做任何改動
```

### 設定 batch_size=101, shuffle_batch_size=100

```
shuffle_batch_size (100) <= batch_size (101)
→ 直接 return，原本的 batch 已經夠大
```

---

## 相關設定

| 設定 | 預設值 | 說明 |
|------|--------|------|
| `datafusion.execution.batch_size` | 8192 | DataFusion 本地計算的 batch 大小 |
| `distributed.shuffle_batch_size` | 8192 | 跨網路傳輸時希望的 batch 大小 |

如果你發現跨 Worker 傳輸效率不好，可以把 `shuffle_batch_size` 調大：

```sql
SET distributed.shuffle_batch_size = 65536;
```

---

## 源碼位置

| 概念 | 行號 |
|------|------|
| 函式入口 | `:13-57` |
| 判斷是否需要介入 | `:23-25` |
| 遍歷 network boundary | `:27-54` |
| 已有 CoalesceBatches 且 size 正確 | `:35-37` |
| 已有 CoalesceBatches 但 size 不對 | `:38-46` |
| 沒有 CoalesceBatches，插入新的 | `:47-53` |
