# LinkedIn Post — Week 01: Spark Broadcast Join

**Posted:** Tuesday, 29 April 2026 · 12:00 BST
**Platform:** LinkedIn
**Category:** Tuesday Code Walkthrough

---

17x faster. One import change. Here's the full story of how I found it, what was actually happening under the hood, and why this pattern will quietly drain your compute budget if you don't know it.

I had a Spark job on a personal project — a 500M-row orders fact table joining a 50K-row products lookup table. Standard star schema. The kind of join that runs in every data warehouse pipeline, multiple times a day.

Default execution: 13 minutes and 47 seconds. 118 GB shuffled across 10 EMR nodes on every single run. At 50 runs a day: $1,200/month in compute.

The fix was one line:

```python
from pyspark.sql.functions import broadcast
```

Same data. Same cluster. Same query logic. 48 seconds. Zero bytes shuffled. $75/month.

Let me explain exactly what was happening, because "shuffle bad, broadcast good" is the kind of advice that sounds obvious until your pipeline breaks at 2am and you can't figure out why.

--- What Sort Merge Join actually does ---

Spark's default join strategy for large tables is Sort Merge Join. Both tables get hash-partitioned on the join key, then sorted, then merged. The partitioning step requires shuffling — moving data across the network so rows with the same key end up on the same executor before the join can happen.

With a 500M-row table: Spark partitions both sides and generates 118 GB of shuffle data. That 118 GB travels across the network, gets written to local disk on each executor, gets read back, and then the actual merge computation happens. Every single run.

The products lookup table is 47 MB. It was being fully shuffled across 10 nodes anyway, because Spark saw it as just another table to partition, not as a small reference dataset that could be handled differently.

--- What Broadcast Hash Join does instead ---

With broadcast, Spark sends the entire small table to every executor once, as a read-only in-memory broadcast variable. Each executor holds the full lookup table locally. When the join runs, it happens entirely on each executor with no network traffic — every row in the 500M-row orders table finds its matching product row locally.

The small table crosses the network once total, broadcast in parallel to all 10 nodes simultaneously. Then zero shuffle. No disk writes for intermediate shuffle data. The bottleneck becomes raw compute, not I/O.

--- Why it didn't trigger automatically ---

Spark auto-broadcasts tables under 10 MB by default via the autoBroadcastJoinThreshold config. Our products table was 47 MB — above the threshold. Spark treated it as "large" and defaulted to Sort Merge Join.

The manual broadcast() hint wraps the DataFrame and instructs the query planner to broadcast regardless of size. For lookup tables up to roughly 150–200 MB on a well-resourced cluster, this almost always wins over shuffle-based joins.

--- Real numbers, 10-node EMR cluster ---

Before broadcast hint:
- Runtime: 13 minutes 47 seconds
- Shuffle data written: 118 GB
- Cost per run (r5.xlarge x10, on-demand): $0.80

After broadcast hint:
- Runtime: 48 seconds
- Shuffle data written: 0 bytes
- Cost per run: $0.05

At 50 runs/day over 30 days: $1,200 → $75. That's $1,125/month saved with one import and one function call.

--- What to watch for ---

Broadcast works until the lookup table grows past your executor memory. If that products table ever hits 2 GB, you'll get OOM errors and the job fails hard with no graceful fallback. Add a size check to your pipeline — assert the lookup table stays below your broadcast threshold, or log an alert when it exceeds a warning level.

Also worth knowing: if someone has set autoBroadcastJoinThreshold to -1 in your SparkSession config to disable automatic broadcasts for performance tuning reasons, manual broadcast() hints still work. The hint overrides the config.

Full code: https://github.com/ameygoes/tuesday-code-walkthroughs/tree/main/week-01-spark-broadcast-join

When was the last time a shuffle join blew your pipeline SLA?

---

**Hashtags:** #ApacheSpark #DataEngineering #PySpark
