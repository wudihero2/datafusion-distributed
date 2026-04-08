# distribute_plan() 深度解析

> `src/distributed_planner/distributed_physical_optimizer_rule.rs` 中的 `distribute_plan()` 函式
> 是整個分散式計畫產生的 **第二步**。它根據 `annotate_plan()` 產生的標註，實際插入網路節點。

---

## 它在整體流程中的位置

```
DistributedPhysicalOptimizerRule::optimize()  （:43-69）
│
├─ Step 1: insert_broadcast_execs()       插入 BroadcastExec（如果有 CollectLeft Join）
├─ Step 2: annotate_plan()                標註 task_count + boundary 類型
├─ Step 3: distribute_plan()  ← 本文件    根據標註，插入 NetworkShuffle/Coalesce/Broadcast
├─ Step 4: batch_coalescing_below_...     在網路邊界下方插入 CoalesceBatchesExec
└─ Step 5: DistributedExec::new()         用 DistributedExec 包裝最終計畫
```

---

## 函式簽名

```rust
fn distribute_plan(
    annotated_plan: AnnotatedPlan,   // annotate_plan() 的輸出
    cfg: &ConfigOptions,             // DataFusion 設定
    query_id: Uuid,                  // 本次查詢的唯一 ID
    stage_id: &mut usize,           // 可變參考，每建一個 Stage 就 +1
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError>
```

回傳值是一棵 **改寫過的 ExecutionPlan 樹**，裡面已經包含 `NetworkShuffleExec` 等分散式節點。

`stage_id` 是一個計數器，從 1 開始。如果函式結束後 `stage_id` 還是 1，
表示整棵計畫不需要分散式（沒插入任何 network boundary），`optimize()` 會直接回傳原始計畫。

---

## 核心邏輯（:87-168）

`distribute_plan()` 是一個 **遞迴函式**，從計畫樹的底部開始往上走：

```
                annotated_plan
               /      |       \
          child_0   child_1   child_2     ← 先遞迴處理所有子節點
              \       |       /
               match plan_or_nb           ← 再根據標註類型決定做什麼
```

### 步驟一：遞迴處理子節點

```rust
let new_children = children
    .into_iter()
    .map(|child| distribute_plan(child, cfg, query_id, stage_id))
    .collect::<Result<Vec<_>, _>>()?;
```

所有子節點先遞迴處理完，拿到改寫後的 `new_children`。

### 步驟二：根據標註類型做不同處理

```rust
match annotated_plan.plan_or_nb {
    PlanOrNetworkBoundary::Plan(plan) if plan.children().is_empty() => { /* 葉節點 */ }
    PlanOrNetworkBoundary::Plan(plan) => { /* 普通中間節點 */ }
    PlanOrNetworkBoundary::Shuffle => { /* 插入 NetworkShuffleExec */ }
    PlanOrNetworkBoundary::Coalesce => { /* 插入 NetworkCoalesceExec */ }
    PlanOrNetworkBoundary::Broadcast => { /* 插入 NetworkBroadcastExec */ }
}
```

以下逐一說明：

---

## 五種情況

### 情況 1：葉節點（:104-110）

```rust
PlanOrNetworkBoundary::Plan(plan) if plan.children().is_empty() => {
    let scaled_up = d_cfg.__private_task_estimator.scale_up_leaf_node(
        &plan,
        annotated_plan.task_count.as_usize(),
        cfg,
    );
    Ok(scaled_up.unwrap_or(plan))
}
```

**做什麼**：葉節點（通常是 `DataSourceExec`）需要放大平行度。

**為什麼**：原本 DataFusion 產生的 `DataSourceExec` 可能有 3 個 file group（3 個 partition），
但現在要跑在 3 個 task 上，每個 task 只應該處理自己的那份。`scale_up_leaf_node()` 會調整
`DataSourceExec` 的分區方式。

**範例**：

```
原始：DataSourceExec: file_groups={3 groups: [[file0], [file1], [file2]]}
      （3 個 partition）

放大後：DataSourceExec: file_groups={3 groups: [[file0], [file1], [file2]]}
        + PartitionIsolatorExec（讓 task 0 只處理 file0、task 1 只處理 file1...）
```

### 情況 2：普通中間節點（:113）

```rust
PlanOrNetworkBoundary::Plan(plan) => plan.with_new_children(new_children),
```

**做什麼**：什麼都不改，只是把處理過的 `new_children` 接上去。

**範例**：`ProjectionExec`、`FilterExec` 等不需要特殊處理的節點。

### 情況 3：Shuffle（:115-129）

```rust
PlanOrNetworkBoundary::Shuffle => {
    // 如果兩邊都只有 1 個 task，不需要 network boundary
    if task_count == 1 && max_child_task_count == Some(1) {
        return require_one_child(new_children);
    }
    let node = Arc::new(NetworkShuffleExec::try_new(
        require_one_child(new_children)?,
        query_id,
        *stage_id,
        task_count,              // 消費端的 task 數
        max_child_task_count,    // 生產端的 task 數
    )?);
    stage_id.add_assign(1);      // stage 計數器 +1
    Ok(node)
}
```

**做什麼**：插入一個 `NetworkShuffleExec`，建立一個新的 Stage。

**觸發時機**：`annotate_plan()` 在 `RepartitionExec(Hash)` 上方標註了 `Shuffle`。

**跳過條件**：如果兩邊都只有 1 個 task，shuffle 沒有意義（資料不需要跨 Worker 搬動）。

### 情況 4：Coalesce（:133-147）

```rust
PlanOrNetworkBoundary::Coalesce => {
    if task_count == 1 && max_child_task_count == Some(1) {
        return require_one_child(new_children);
    }
    let node = Arc::new(NetworkCoalesceExec::try_new(
        require_one_child(new_children)?,
        query_id,
        *stage_id,
        task_count,
        max_child_task_count,
    )?);
    stage_id.add_assign(1);
    Ok(node)
}
```

**做什麼**：插入 `NetworkCoalesceExec`，把多個 task 的結果收攏到較少的 task。

**觸發時機**：`CoalescePartitionsExec` 或 `SortPreservingMergeExec` 的子節點。

### 情況 5：Broadcast（:151-165）

```rust
PlanOrNetworkBoundary::Broadcast => {
    if task_count == 1 && max_child_task_count == Some(1) {
        return require_one_child(new_children);
    }
    let node = Arc::new(NetworkBroadcastExec::try_new(
        require_one_child(new_children)?,
        query_id,
        *stage_id,
        task_count,
        max_child_task_count,
    )?);
    stage_id.add_assign(1);
    Ok(node)
}
```

**做什麼**：插入 `NetworkBroadcastExec`，把小表廣播到所有消費端 task。

**觸發時機**：`BroadcastExec` 在 `CoalescePartitionsExec` 下方時。

---

## 完整範例演示

以 `SELECT "RainToday", COUNT(*) FROM weather GROUP BY "RainToday" ORDER BY count(*)` 為例。

### 輸入：annotate_plan() 的輸出

```
ProjectionExec:                     Maximum(1)
  SortPreservingMergeExec:          Maximum(1)
    [Coalesce]:                     Maximum(1)       ← 需要插入 NetworkCoalesceExec
      SortExec:                     Desired(2)
        ProjectionExec:             Desired(2)
          AggregateExec(Final):     Desired(2)
            [Shuffle]:              Desired(2)       ← 需要插入 NetworkShuffleExec
              RepartitionExec(Hash):Desired(3)
                AggregateExec(Partial): Desired(3)
                  DataSourceExec:   Desired(3)
```

### distribute_plan() 遞迴執行過程

```
第 1 步：遞迴到最底部 — DataSourceExec（葉節點）
  → scale_up_leaf_node()，加上 PartitionIsolatorExec
  → 結果：PartitionIsolatorExec → DataSourceExec

第 2 步：往上 — AggregateExec(Partial)（普通節點）
  → with_new_children()，不改
  → 結果：AggregateExec(Partial) → PartitionIsolatorExec → DataSourceExec

第 3 步：往上 — RepartitionExec(Hash)（普通節點）
  → with_new_children()，不改
  → 結果：RepartitionExec → AggregateExec(Partial) → ...

第 4 步：往上 — [Shuffle]（★ 插入 NetworkShuffleExec）
  → NetworkShuffleExec::try_new(
      input = RepartitionExec → AggregateExec(Partial) → ...,
      query_id,
      stage_id = 1,     ← Stage 1
      task_count = 2,    ← 消費端 2 個 task
      input_task_count = 3,  ← 生產端 3 個 task
    )
  → stage_id 變成 2
  → 結果：NetworkShuffleExec(Stage 1)

第 5 步：往上 — AggregateExec(Final)、ProjectionExec、SortExec（普通節點）
  → with_new_children()，不改
  → 結果：SortExec → ... → AggregateExec(Final) → NetworkShuffleExec

第 6 步：往上 — [Coalesce]（★ 插入 NetworkCoalesceExec）
  → NetworkCoalesceExec::try_new(
      input = SortExec → ... → NetworkShuffleExec,
      query_id,
      stage_id = 2,      ← Stage 2
      task_count = 1,     ← 消費端 1 個 task
      input_task_count = 2, ← 生產端 2 個 task
    )
  → stage_id 變成 3
  → 結果：NetworkCoalesceExec(Stage 2)

第 7 步：往上 — SortPreservingMergeExec、ProjectionExec（普通節點）
  → with_new_children()，不改
```

### 最終輸出

```
ProjectionExec
  SortPreservingMergeExec
    NetworkCoalesceExec (Stage 2, 2 input tasks → 1 task)
      SortExec
        ProjectionExec
          AggregateExec(Final)
            NetworkShuffleExec (Stage 1, 3 input tasks → 2 tasks)
              RepartitionExec(Hash, 放大後的 partition 數)
                AggregateExec(Partial)
                  PartitionIsolatorExec
                    DataSourceExec
```

回到 `optimize()`，這棵樹最後被包成：

```rust
Ok(Arc::new(DistributedExec::new(distributed)))
```

---

## 關鍵設計決策

### 為什麼 stage_id == 1 時回傳原始計畫？（:63-65）

```rust
if stage_id == 1 {
    return Ok(original);
}
```

如果走完整棵樹，一個 Stage 都沒建立，表示計畫不需要分散式。
可能原因：Worker 數為 0、或所有資料都在同一個 partition 上。

### 為什麼 1-to-1 時跳過 network boundary？（:118-120, :136-138, :154-156）

```rust
if task_count == 1 && max_child_task_count == Some(1) {
    return require_one_child(new_children);
}
```

兩邊都只有 1 個 task，資料根本不需要跨網路搬動，加 network boundary 只是浪費。

### NetworkShuffleExec::try_new() 做了什麼？

它不只是建立節點，還會 **放大 RepartitionExec 的 partition 數**（`network_shuffle.rs:139-146`）：

```rust
// 原本 RepartitionExec 產生 8 個 partition
// 乘以 task_count=2，變成 16 個 partition
// 這樣每個 task 可以拉取屬於自己的 8 個 partition
let scaled = RepartitionExec::try_new(
    child,
    scale_partitioning(partitioning, |p| p * task_count),
)?;
```

---

## 源碼位置速查

| 概念 | 行號 | 說明 |
|------|------|------|
| `optimize()` 入口 | `:43-69` | 五步驟的 orchestrator |
| `distribute_plan()` | `:87-168` | 遞迴改寫核心 |
| 遞迴處理子節點 | `:97-100` | 先遞迴再處理自己 |
| 葉節點放大 | `:104-110` | `TaskEstimator::scale_up_leaf_node()` |
| 普通節點 pass-through | `:113` | `with_new_children()` |
| 插入 Shuffle | `:121-129` | `NetworkShuffleExec::try_new()` |
| 插入 Coalesce | `:139-147` | `NetworkCoalesceExec::try_new()` |
| 插入 Broadcast | `:157-165` | `NetworkBroadcastExec::try_new()` |
| 1-to-1 跳過 | `:118-120` | 避免不必要的 network boundary |
| stage_id 未增長則跳過 | `:63-65` | 不需要分散式 |
