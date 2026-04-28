# Week 01 — Spark Broadcast Join

**17x faster. One import change.**

This is the code from the LinkedIn post — a real fix I applied to a Spark job on a personal project that was costing $1,200/month in EMR compute.

---

## The Problem

500M-row orders fact table joining a 50K-row products lookup table.

Default Spark execution (Sort Merge Join):
- Runtime: **13 minutes 47 seconds**
- Shuffle data written: **118 GB**
- Cost per run (10-node r5.xlarge, on-demand): **$0.80**
- At 50 runs/day × 30 days: **$1,200/month**

---

## The Fix

```python
from pyspark.sql.functions import broadcast

result = orders.join(broadcast(products), "product_id")
```

One import. One function call.

After:
- Runtime: **48 seconds**
- Shuffle data written: **0 bytes**
- Cost per run: **$0.05**
- Monthly cost: **$75**

---

## Why It Works

**Sort Merge Join** (Spark default for large tables):
1. Hash-partition both tables on the join key
2. Shuffle both across the network so matching keys land on the same executor
3. Sort both sides, then merge

With a 500M-row table, step 2 moves 118 GB over the wire on every run.

**Broadcast Hash Join**:
1. Send the small table to every executor once as a read-only in-memory variable
2. Each executor joins locally — zero network traffic

The small table (47 MB) crosses the network once. The large table never moves.

---

## Why It Didn't Trigger Automatically

Spark auto-broadcasts tables under `spark.sql.autoBroadcastJoinThreshold` (10 MB by default).

The products lookup was **47 MB** — above the threshold. Spark treated both tables as "large" and defaulted to Sort Merge Join.

The `broadcast()` hint overrides this. For lookup tables up to ~150–200 MB on a well-resourced cluster, manual broadcast almost always wins.

---

## Running Locally

```bash
pip install pyspark
python benchmark.py
```

The script generates 2M synthetic orders + 50K products locally, runs both join strategies, and prints the timing comparison.

---

## What to Watch For

**OOM risk**: If the lookup table grows past executor memory, you'll get an OOM error with no graceful fallback. Add a size assertion in your pipeline:

```python
product_size_mb = products.count() * avg_row_bytes / 1e6
assert product_size_mb < 150, f"Products table too large to broadcast: {product_size_mb:.0f} MB"
```

**Disabled auto-broadcast**: If your SparkSession has `autoBroadcastJoinThreshold = -1`, manual `broadcast()` hints still work. The hint overrides the config.

---

## LinkedIn Post

See [`post.md`](post.md) for the full post that went with this code.

---

*Part of [@AccidentalDataEngineer](https://www.linkedin.com/in/ameygoes/) — Tuesday Code Walkthroughs.*
*One real fix, every Tuesday.*
