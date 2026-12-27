### Que: If you are getting out of memory error while executing any spark job ? What are the steps you would take to fix the issue ?

Here’s a **Driver OOM vs Executor OOM** comparison you can use in interviews:

| Aspect                      | Driver OOM                                                                                                                    | Executor OOM                                                                                                                                                         |
| --------------------------- | ----------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Root cause**              | Too much data collected/processed on driver (e.g., `collect()`, `toPandas()`, huge broadcast).                                | Executors overloaded by large partitions, skewed data, expensive shuffles, or caching too much.                                                                      |
| **Immediate fix**           | Increase `spark.driver.memory`, avoid `collect()`, disable unnecessary broadcast joins.                                       | Increase `spark.executor.memory`, add more executors, repartition data.                                                                                              |
| **Typical symptoms**        | Job crashes when trying to collect or display data, driver node fails.                                                        | Some tasks fail on executors with OOM, often retrying the same partition until job fails.                                                                            |
| **Data movement**           | Happens when results are pulled to driver.                                                                                    | Happens when shuffle/aggregation puts too much load on executors.                                                                                                    |
| **Optimization strategies** | - Avoid driver-heavy ops.<br>- Push filters/aggregations early.<br>- Use `limit()` for debugging instead of full `collect()`. | - Handle data skew (salting, skew hints).<br>- Tune `spark.sql.shuffle.partitions`.<br>- Persist wisely (disk if needed).<br>- Use broadcast joins (if small table). |
| **Long-term fix**           | Monitor driver usage, refactor code, break lineage with checkpoints.                                                          | Monitor executor usage, repartition properly, design data pipelines for balanced load.                                                                               |

👉 Interview-ready summary:
*"If driver OOM happens, it’s usually because data is being collected or broadcast to the driver, so I’d increase driver memory temporarily and refactor code to avoid driver-side heavy ops.
If executors OOM, it’s usually due to skewed or large partitions, so I’d increase executor memory/scale out, repartition the data, and optimize joins or caching."*

------


### Ans:
🔍 1. Identify the Root Cause
Check Spark UI → Stages/Executors tabs for failed tasks and memory usage.

Look at logs for errors like: java.lang.OutOfMemoryError: Java heap space or GC overhead limit exceeded.


| Area                   | Fix Step / Recommendation                                                | Syntax / Configuration Example                                  |
| ---------------------- | ------------------------------------------------------------------------ | --------------------------------------------------------------- |
| **Executor Memory**    | Increase executor heap memory                                            | `spark.executor.memory = "8g"`                                  |
| **Driver Memory**      | Increase if OOM occurs on driver (e.g. due to `collect()`, `toPandas()`) | `spark.driver.memory = "4g"`                                    |
| **Shuffle Partitions** | Reduce number of shuffle partitions to avoid memory bloat                | `spark.sql.shuffle.partitions = 50`                             |
| **Broadcast Joins**    | Avoid broadcasting large tables or increase threshold                    | `spark.sql.autoBroadcastJoinThreshold = 50MB`                   |
| **Data Skew**          | Handle skew using `repartition()`, or salting technique                  | `df.repartition("key")` or salting logic                        |
| **Caching**            | Avoid caching large DataFrames unless reused frequently                  | Avoid `df.cache()` on large, one-time-use data                  |
| **Partitioning**       | Balance partition sizes (avoid very large or very small partitions)      | `df.repartition(200)` or `df.coalesce(50)`                      |
| **Serialization**      | Use more efficient serializer                                            | `spark.serializer = org.apache.spark.serializer.KryoSerializer` |
| **GC Tuning**          | Tune garbage collection if frequent GC seen in logs                      | `spark.executor.extraJavaOptions = "-XX:+UseG1GC"`              |
| **Join Strategy**      | Use `broadcast()` for small tables or optimize join order                | `df1.join(broadcast(df2), "key")`                               |

- Rerun with increased memory or adjusted logic and monitor metrics in Spark UI.

-----------
✅ General Rule of Thumb:
1 partition per 128 MB – 256 MB of input data.

Partitions ≥ 2–3x number of CPU cores for good parallelism.
🔧 Example:
Data size = 25 GB

25 GB = 25,600 MB

25,600 / 128 = 200 → So use df.repartition(200)

If you have 16 cores across cluster, having 200 partitions ensures better task parallelism.

---------
🔄 What is a Shuffle?
A shuffle is when data is re-distributed across the cluster, usually due to aggregations or joins.
Each resulting partition is called a shuffle partition.

In Spark, shuffle partitions are the number of output partitions created after a shuffle operation like:

- groupBy()

- join()

- orderBy()

use below command to control the number of shuffle partition at configuration level :-
```
spark.conf.set("spark.sql.shuffle.partitions", 200)  # default = 200
```
-----------------

