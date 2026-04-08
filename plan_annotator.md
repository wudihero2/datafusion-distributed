# Plan Annotator 深度解析

> `src/distributed_planner/plan_annotator.rs` 是分散式計畫產生的 **第一步**。
> 它不改動計畫結構，只是標註每個節點「需要幾個 task」和「哪裡需要網路邊界」。

---

## 它在整體流程中的位置

```
SQL → Logical Plan → Physical Plan
                          │
                    DistributedPhysicalOptimizerRule::optimize()
                          │
            ┌─────────────┼─────────────────┐
            │             │                 │
            ▼             ▼                 ▼
     Step 1          Step 2            Step 3
  insert_broadcast  annotate_plan    distribute_plan
  （插入 Broadcast） （本文件）        （根據標註插入
                    標註 task_count    NetworkShuffle/
                    和 boundary 類型   Coalesce/Broadcast）
```

`annotate_plan()` 的輸出是一棵 `AnnotatedPlan` 樹，`distribute_plan()` 再根據標註做實際改寫。

---

## 核心資料結構

### AnnotatedPlan（:45-55）

```rust
pub struct AnnotatedPlan {
    plan_or_nb: PlanOrNetworkBoundary,  // 這個節點是什麼
    children: Vec<AnnotatedPlan>,        // 標註過的子節點
    task_count: TaskCountAnnotation,     // 應該用幾個 task
}
```

### PlanOrNetworkBoundary（:19-24）

```rust
enum PlanOrNetworkBoundary {
    Plan(Arc<dyn ExecutionPlan>),  // 普通節點，保持原樣
    Shuffle,                       // 這裡需要插入 NetworkShuffleExec
    Coalesce,                      // 這裡需要插入 NetworkCoalesceExec
    Broadcast,                     // 這裡需要插入 NetworkBroadcastExec
}
```

### TaskCountAnnotation

```rust
enum TaskCountAnnotation {
    Desired(usize),  // 「希望」用這麼多 task（可被其他節點覆蓋）
    Maximum(usize),  // 「最多」只能用這麼多 task（硬性上限）
}
```

**區別很重要**：
- `Desired(3)` + `Desired(4)` → 取大的 → `Desired(4)`
- `Maximum(1)` + `Desired(4)` → 受限制 → `Maximum(1)`
- `Maximum(2)` + `Maximum(3)` → 取小的 → `Maximum(2)`

---

## 演算法：由下往上標註

`annotate_plan()` 從葉節點開始，遞迴往上標註。分五個階段：

### 階段 1：葉節點估算 task 數

```
         ?
         │
         ?
         │
    DataSourceExec ← 3 個 parquet 檔案
                     TaskEstimator 說 → Desired(3)
```

葉節點（通常是 `DataSourceExec`）透過 `TaskEstimator` trait 決定需要幾個 task。
預設實作根據 `files_per_task` 設定計算：3 個檔案 / 每 task 1 個檔案 = 3 個 task。

如果無法估算，預設 `Maximum(1)`（不可分散）。

### 階段 2：中間節點繼承 task 數

```
    AggregateExec(Partial) ← 繼承子節點 → Desired(3)
         │
    DataSourceExec ← Desired(3)
```

中間節點的 task_count 規則：
- **多個子節點取最大**：`Desired(a)` vs `Desired(b)` → `Desired(max(a,b))`
- **Maximum 優先**：`Maximum(a)` vs `Desired(b)` → `Maximum(a)`
- **多個 Maximum 取最小**：`Maximum(a)` vs `Maximum(b)` → `Maximum(min(a,b))`

### 階段 3：辨識需要網路邊界的地方

遇到以下節點時，插入 `PlanOrNetworkBoundary`：

| 遇到的節點 | 邊界類型 | 觸發條件 |
|-----------|---------|---------|
| `RepartitionExec(Hash)` | **Shuffle** | Hash Repartition 需要跨 Worker 交換資料 |
| `CoalescePartitionsExec` 的子節點 | **Coalesce** | 合併所有 partition 到一個節點 |
| `SortPreservingMergeExec` 的子節點 | **Coalesce** | 同上，排序合併 |
| `BroadcastExec` 在 Coalesce 下方 | **Broadcast** | Build side 需要廣播到所有 Worker |

### 階段 4：向下傳播 task_count

一旦標註了網路邊界，boundary 以下的所有節點屬於同一個 Stage。
此時呼叫 `propagate_task_count()`（:289-341）把確定的 task_count 傳播給 Stage 內所有節點。

### 階段 5：計算邊界以上的 task_count

在邊界之上，下一個 Stage 的 task_count 會根據 **基數效應** 調整（:361-388）：

```rust
fn calculate_scale_factor(annotation, f) -> f64 {
    match plan.cardinality_effect() {
        CardinalityEffect::LowerEqual => sf / f,   // 資料量變少 → task 可以少一些
        CardinalityEffect::GreaterEqual => sf * f,  // 資料量變多 → task 應該多一些
        _ => sf,
    }
}
```

`f` 是 `cardinality_task_count_factor`（預設 1.0），可調整。

---

## 完整範例演示

以 `SELECT "RainToday", COUNT(*) FROM weather GROUP BY "RainToday" ORDER BY count(*)` 為例，
3 個 Worker、3 個 parquet 檔案。

### 原始 Physical Plan（DataFusion 產生）

```
ProjectionExec
  └─ SortPreservingMergeExec
       └─ SortExec
            └─ ProjectionExec
                 └─ AggregateExec(Final, Hash)
                      └─ RepartitionExec(Hash [RainToday])
                           └─ AggregateExec(Partial)
                                └─ DataSourceExec (3 files)
```

### Step 1：由下往上標註 task_count

```
ProjectionExec                          ← ?（還沒算）
  └─ SortPreservingMergeExec            ← ?
       └─ SortExec                      ← ?
            └─ ProjectionExec           ← ?
                 └─ AggregateExec(Final)← ?
                      └─ RepartitionExec(Hash)  ← ?
                           └─ AggregateExec(Partial) ← 繼承子節點 Desired(3)
                                └─ DataSourceExec    ← TaskEstimator → Desired(3)
```

### Step 2：繼承往上傳播

```
ProjectionExec                          ← Desired(3) 繼承
  └─ SortPreservingMergeExec            ← Desired(3) 繼承
       └─ SortExec                      ← Desired(3) 繼承
            └─ ProjectionExec           ← Desired(3) 繼承
                 └─ AggregateExec(Final)← Desired(3) 繼承
                      └─ RepartitionExec(Hash)  ← Desired(3) 繼承
                           └─ AggregateExec(Partial) ← Desired(3)
                                └─ DataSourceExec    ← Desired(3)
```

### Step 3：辨識網路邊界

```
ProjectionExec                          Desired(3)
  └─ SortPreservingMergeExec            Desired(3)
       └─ ★ [Coalesce] ★               ← SortPreservingMergeExec 的子節點需要 Coalesce
            └─ SortExec                 Desired(3)
                 └─ ProjectionExec      Desired(3)
                      └─ AggregateExec(Final)  Desired(3)
                           └─ ★ [Shuffle] ★   ← RepartitionExec(Hash) 需要 Shuffle
                                └─ RepartitionExec(Hash) Desired(3)
                                     └─ AggregateExec(Partial) Desired(3)
                                          └─ DataSourceExec    Desired(3)
```

### Step 4：向下傳播 + 基數效應調整

**Shuffle 邊界**：下面的 Stage（Stage 1）task_count = Desired(3)，向下傳播。

**Shuffle 邊界以上**：AggregateExec(Final) 的 `cardinality_effect()` 是 `LowerEqual`
（聚合會減少資料量），所以上面的 Stage 可以用較少的 task。
`3 / 1.0 = 3` → 因為預設 factor 是 1.0，這裡沒有縮減，但如果設成 2.0 就會變成 `ceil(3/2) = 2`。

**Coalesce 邊界**：Coalesce 意味著「收攏到一個節點」，所以 Coalesce 以上自動設為 `Maximum(1)`。

### 最終標註結果

```
ProjectionExec                          Maximum(1)    ─┐
  └─ SortPreservingMergeExec            Maximum(1)     │ 頂層 Stage
       └─ [Coalesce]                    Maximum(1)    ─┘ （1 task）
            └─ SortExec                 Desired(2)    ─┐
                 └─ ProjectionExec      Desired(2)     │
                      └─ AggregateExec(Final) Desired(2)│ Stage 2
                           └─ [Shuffle]       Desired(2)─┘ （2 tasks）
                                └─ RepartitionExec    Desired(3) ─┐
                                     └─ AggregateExec(Partial) Desired(3) │ Stage 1
                                          └─ DataSourceExec  Desired(3) ─┘ （3 tasks）
```

（注意：實際測試中因為 `cardinality_task_count_factor` 預設 1.0，Stage 2 的 task 數從 3 被 `LowerEqual` 效應調成 2。）

這個標註結果和測試快照完全吻合：

```
ProjectionExec: task_count=Maximum(1)
  SortPreservingMergeExec: task_count=Maximum(1)
    [NetworkBoundary] Coalesce: task_count=Maximum(1)
      SortExec: task_count=Desired(2)
        ProjectionExec: task_count=Desired(2)
          AggregateExec: task_count=Desired(2)
            [NetworkBoundary] Shuffle: task_count=Desired(2)
              RepartitionExec: task_count=Desired(3)
                AggregateExec: task_count=Desired(3)
                  DataSourceExec: task_count=Desired(3)
```

---

## 更多場景

### 場景：Broadcast Join

```sql
SELECT a.*, b.* FROM big_table a
INNER JOIN small_table b ON a.key = b.key
```

```
HashJoinExec(CollectLeft)               Desired(4)
  ├─ CoalescePartitionsExec             Desired(4)
  │    └─ [Broadcast]                   Desired(4)   ← 小表要廣播
  │         └─ BroadcastExec            Desired(2)   ← 小表自己的 task 數
  │              └─ DataSourceExec      Desired(2)
  └─ DataSourceExec (big_table)         Desired(4)   ← 大表繼承 probe side
```

Broadcast 邊界的特殊處理：`propagate_task_count()` 遇到 `Broadcast` 時，
只傳播 `Maximum` cap 給 build side，不會強制 build side 用跟 probe side 一樣多的 task。

### 場景：Union All（ChildrenIsolatorUnion）

```sql
SELECT * FROM table_a
UNION ALL
SELECT * FROM table_b
UNION ALL
SELECT * FROM table_c
```

```
ChildrenIsolatorUnionExec              Desired(6)    ← 3 個子節點的 task 加總
  ├─ DataSourceExec (table_a, 2 files)  Maximum(2)
  ├─ DataSourceExec (table_b, 2 files)  Maximum(2)
  └─ DataSourceExec (table_c, 2 files)  Maximum(2)
```

Union 的 task 數 = 所有子節點的 task 數加總，
每個子節點的 task 數被 `Maximum` 限制在自己估算的範圍內。

---

## 關鍵源碼位置速查

| 概念 | 行號 | 說明 |
|------|------|------|
| `PlanOrNetworkBoundary` enum | `:19-24` | 四種標註類型 |
| `AnnotatedPlan` struct | `:45-55` | 標註後的計畫節點 |
| `annotate_plan()` 入口 | `:161-166` | 公開函式 |
| `_annotate_plan()` 主邏輯 | `:168-401` | 遞迴標註 |
| 葉節點估算 | `:188-207` | TaskEstimator 決定 task 數 |
| Union 特殊處理 | `:212-220` | 子節點 task 加總 |
| CollectLeft Join 處理 | `:221-227` | 未開啟 broadcast 時限制為 1 task |
| 子節點 task 合併規則 | `:233-240` | Desired/Maximum 的合併邏輯 |
| Hash Repartition → Shuffle | `:253-260` | 插入 Shuffle 邊界 |
| Coalesce/SortMerge → Coalesce | `:261-284` | 插入 Coalesce 或 Broadcast 邊界 |
| `propagate_task_count()` | `:289-341` | 向下傳播確定的 task 數 |
| `calculate_scale_factor()` | `:361-380` | 根據基數效應調整下一個 Stage 的 task 數 |
| Coalesce 以上強制 `Maximum(1)` | `:353-356` | Coalesce 意味著收攏到單一 task |
