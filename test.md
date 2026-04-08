# Testing Distributed SQL Execution

This guide shows how to run a distributed SQL cluster locally and trace the execution plan transformations.

## Prerequisites

```bash
git lfs install
git lfs checkout
```

## 1. Start Worker Cluster

Open separate terminals for each worker:

```bash
# Terminal 1
cargo run --example localhost_worker -- 8080

# Terminal 2
cargo run --example localhost_worker -- 8081
```

## 2. Run a Distributed SQL Query

In a new terminal, run the client with `DISTRIBUTED_DEBUG_FILE` to trace plan transformations:

```bash
DISTRIBUTED_DEBUG_FILE=debug_plan.txt cargo run --example localhost_run -- \
  'SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)' \
  --cluster-ports 8080,8081
```

## 3. View Debug Output

```bash
cat debug_plan.txt
```

The file contains the plan at each transformation step:

- **Step 0**: Original physical plan (after CoalescePartitions if needed)
- **Step 1**: After `insert_broadcast_execs` (broadcast join detection)
- **Step 2**: After `annotate_plan` (task count annotations + boundary decisions)
- **Step 3**: After `distribute_plan` (network boundaries placed, with Stage boxes)
- **Step 4**: After `batch_coalescing_below_network_boundaries` (CoalesceBatches inserted)
- **Step 5**: Final `DistributedExec` wrapper
- **Worker received plan**: Each worker logs the plan it received (per task)

## 4. View Distributed Plan (without debug file)

Use the `--show-distributed-plan` flag to print the final distributed plan to stdout:

```bash
cargo run --example localhost_run -- \
  'SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)' \
  --cluster-ports 8080,8081 \
  --show-distributed-plan
```

## Example SQL Queries

### Simple SELECT
```bash
DISTRIBUTED_DEBUG_FILE=debug_plan.txt cargo run --example localhost_run -- \
  'SELECT * FROM weather LIMIT 10' \
  --cluster-ports 8080,8081
```

### GROUP BY Aggregation
```bash
DISTRIBUTED_DEBUG_FILE=debug_plan.txt cargo run --example localhost_run -- \
  'SELECT count(*), "RainToday" FROM weather GROUP BY "RainToday" ORDER BY count(*)' \
  --cluster-ports 8080,8081
```

### JOIN
```bash
DISTRIBUTED_DEBUG_FILE=debug_plan.txt cargo run --example localhost_run -- \
  'SELECT a."MinTemp", b."MaxTemp" FROM weather a INNER JOIN weather b ON a."RainToday" = b."RainToday" LIMIT 10' \
  --cluster-ports 8080,8081
```

### UNION ALL
```bash
DISTRIBUTED_DEBUG_FILE=debug_plan.txt cargo run --example localhost_run -- \
  'SELECT "MinTemp", "RainToday" FROM weather WHERE "MinTemp" > 10.0 UNION ALL SELECT "MaxTemp", "RainToday" FROM weather WHERE "MaxTemp" < 30.0' \
  --cluster-ports 8080,8081
```

### DISTINCT
```bash
DISTRIBUTED_DEBUG_FILE=debug_plan.txt cargo run --example localhost_run -- \
  'SELECT DISTINCT "RainToday", "WindGustDir" FROM weather' \
  --cluster-ports 8080,8081
```

## Tips

- Clear the debug file between runs: `rm -f debug_plan.txt`
- Workers can be reused across multiple client runs without restarting.
- The `DISTRIBUTED_DEBUG_FILE` env var must be set on **both** the client and worker processes to capture the full trace (client-side plan transformation + worker-side plan reception).
