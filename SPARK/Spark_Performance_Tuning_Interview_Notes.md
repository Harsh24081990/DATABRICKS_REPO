# Apache Spark Performance Tuning - Interview Notes

> **Scope:** Open-source Apache Spark (Spark SQL, DataFrames, RDDs, and cluster deployments). This guide is intentionally **not Databricks-specific**. Examples mainly target Spark 3.x/4.x; check defaults and deployment support for your Spark version.
>
> **Last reviewed:** December 2026 | **Audience:** Data Engineering interviews and production troubleshooting

## Contents

1. [Performance tuning approach](#1-performance-tuning-approach)
2. [Dynamic resource allocation](#2-dynamic-resource-allocation)
3. [Driver and executor sizing](#3-driver-and-executor-sizing)
4. [Parallelism and partition tuning](#4-parallelism-and-partition-tuning)
5. [Adaptive Query Execution (AQE)](#5-adaptive-query-execution-aqe)
6. [Join optimization and shuffle reduction](#6-join-optimization-and-shuffle-reduction)
7. [File formats, file sizes, and pruning](#7-file-formats-file-sizes-and-pruning)
8. [Caching and persistence](#8-caching-and-persistence)
9. [Avoiding expensive UDFs](#9-avoiding-expensive-udfs)
10. [Serialization and memory tuning](#10-serialization-and-memory-tuning)
11. [Statistics and query plans](#11-statistics-and-query-plans)
12. [Spark UI, event logs, and troubleshooting](#12-spark-ui-event-logs-and-troubleshooting)
13. [How to inspect executors, cores, and logs](#13-how-to-inspect-executors-cores-and-logs)
14. [Interview questions and answers](#14-interview-questions-and-answers)
15. [One-page checklist](#15-one-page-checklist)
16. [Official references](#16-official-references)

---

## 1. Performance tuning approach

Performance tuning is not simply increasing executors or memory. A good process is:

1. **Measure:** Record total duration, input data size, shuffle read/write, spills, task times, and failures.
2. **Diagnose:** Inspect the physical plan and Spark UI for bottlenecks (skew, excess shuffle, small files, I/O, CPU, garbage collection, or out-of-memory errors).
3. **Change one thing:** For example, use a broadcast join or adjust shuffle partitions.
4. **Compare:** Benchmark with representative data and equivalent cluster resources.
5. **Keep changes that help:** Tuning values depend on the workload and deployment platform.

**Common goal:** Process the same data correctly with lower latency and/or lower resource cost.

## 2. Dynamic resource allocation

Spark Dynamic Allocation **adds or removes executors based on pending work and executor idleness**. It is an Apache Spark feature; it is different from increasing the number of physical/virtual worker nodes.

### Example: `spark-defaults.conf`

The file normally lives at `$SPARK_HOME/conf/spark-defaults.conf` (or the configuration directory used by your deployment).

```properties
spark.dynamicAllocation.enabled true
spark.dynamicAllocation.minExecutors 2
spark.dynamicAllocation.initialExecutors 2
spark.dynamicAllocation.maxExecutors 10
spark.dynamicAllocation.shuffleTracking.enabled true
```

**Requirement:** Dynamic allocation must preserve shuffle data while removing executors. Supported approaches include shuffle tracking (available in Spark 3.0+, on by default in recent Spark), an external shuffle service, or supported decommission/shuffle-storage mechanisms. Simply setting `enabled=true` is not enough on every deployment.

### Equivalent `spark-submit` example

```bash
spark-submit \
  --master yarn \
  --deploy-mode client \
  --conf spark.dynamicAllocation.enabled=true \
  --conf spark.dynamicAllocation.shuffleTracking.enabled=true \
  --conf spark.dynamicAllocation.minExecutors=2 \
  --conf spark.dynamicAllocation.maxExecutors=10 \
  job.py
```

Replace `--master yarn` with your actual cluster manager. Dynamic allocation support and behavior can vary by cluster manager and resource quotas.

### SparkSession example

```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("SparkPerformanceDemo")
    .config("spark.dynamicAllocation.enabled", "true")
    .config("spark.dynamicAllocation.shuffleTracking.enabled", "true")
    .getOrCreate()
)
```

**Caution:** Set cluster/resource allocation settings **before application startup** where possible. If SparkSession already exists, some settings cannot take effect retroactively. SparkSession code does not create worker machines.

**Interview answer:** Dynamic allocation manages the number of active executors for an application, according to workload demand and available cluster resources.

## 3. Driver and executor sizing

| Resource | Main responsibility | If undersized | If oversized |
|---|---|---|---|
| Driver memory | Query planning, task coordination, collected results | Driver OOM, scheduling trouble | Unused capacity / cost |
| Executor memory | Task execution, shuffle/cache memory | OOM, disk spilling, GC overhead | Less parallelism if too few executors fit |
| Executor cores | Simultaneous tasks per executor | Underutilized CPU | Contention / large GC pressure |
| Executor memory overhead | Off-heap/native/process overhead, including Python workers | Container killed or memory errors | Wasted reservation |

### `spark-submit` example

```bash
spark-submit \
  --executor-memory 4G \
  --executor-cores 4 \
  --driver-memory 2G \
  --conf spark.executor.memoryOverhead=1G \
  job.py
```

These are **illustrative values, not universal recommendations**. In cluster mode, available flags and how the driver is placed vary by resource manager.

For Airflow's `SparkSubmitOperator`, pass relevant arguments such as `executor_memory`, `executor_cores`, `driver_memory`, and `conf`. For Kubernetes, resources can also be configured through Spark properties and deployment manifests; YAML keys are not interchangeable with Spark properties by default.

**Correction to an often-repeated tip:** Do not assume environment variables such as `SPARK_EXECUTOR_CORES` are a portable replacement for `--executor-cores`. Prefer documented Spark properties / `spark-submit` flags. `SPARK_DRIVER_MEMORY` is recognized by Spark launch scripts in some deployment setups, but launch-time settings are safest specified explicitly.

**Avoid:** `df.collect()` or `df.toPandas()` on large datasets; these can overwhelm the driver.

## 4. Parallelism and partition tuning

### Important settings

| Configuration | Primarily controls | Practical guidance |
|---|---|---|
| `spark.default.parallelism` | Default task parallelism for many **RDD** operations | Depends on total cores and operation |
| `spark.sql.shuffle.partitions` | Initial partitions for SQL/DataFrame shuffles | Tune using shuffle metrics; AQE may coalesce partitions |
| `spark.sql.files.maxPartitionBytes` | Target bytes packed into each file scan partition | Default is often 128 MiB; check your version |

```python
spark.conf.set("spark.sql.shuffle.partitions", "200")
print(spark.sparkContext.defaultParallelism)
print(spark.conf.get("spark.sql.shuffle.partitions"))
```

> **Do not confuse:** `spark.default.parallelism` with `spark.sql.shuffle.partitions`. Setting the first to the number of CPU cores is not a universal Spark SQL tuning rule.

### `repartition()` vs `coalesce()`

```python
# Redistribute data across 100 partitions (usually a full shuffle).
df_balanced = df.repartition(100)

# Partition by a join/grouping key; may help downstream distribution.
df_by_key = df.repartition(100, "customer_id")

# Reduce to 20 partitions with a narrow transformation where possible.
df_smaller = df.coalesce(20)
```

- `repartition()` generally **shuffles**; useful for balancing skewed or uneven input and increasing partitions.
- `coalesce()` generally **reduces** partitions without a full shuffle; can produce imbalanced tasks.
- A partition around **128 MiB** is a **starting heuristic**, not a required size. Appropriate sizes depend on compressed vs in-memory data, CPU, shuffle, memory, and storage.
- `df.write.partitionBy("date")` creates **directory/table partitions** in output storage; it is **not** the same as `df.repartition()`.
- Too few partitions underuse the cluster; too many create scheduling overhead and small files.

## 5. Adaptive Query Execution (AQE)

**AQE** changes the physical SQL query plan **during execution** based on runtime statistics. AQE became a major feature in Spark **3.0** and has been enabled by default in Apache Spark since **3.2**.

Typical benefits:

1. Coalesces many small post-shuffle partitions.
2. Handles skewed partitions in supported joins.
3. Can switch a sort-merge join to a broadcast-hash join if runtime sizes permit.

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
```

Verify the current value before modifying it:

```python
print(spark.conf.get("spark.sql.adaptive.enabled"))
```

**Correct spelling:** `spark.sql.adaptive.enabled`, not `spark.sql.adaptive.enable`.

## 6. Join optimization and shuffle reduction

### Broadcast small tables

Broadcasting the small join side can avoid a large shuffle on that side (and often on both sides for a broadcast hash join).

```python
from pyspark.sql.functions import broadcast

result = large_orders.join(
    broadcast(small_customers),
    on="customer_id",
    how="inner",
)
```

```python
# 10 MiB automatic broadcast threshold (example)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10 * 1024 * 1024)
```

The standard Spark SQL default is commonly **10 MiB**. `-1` disables automatic broadcast selection, but an explicit hint can still request broadcasting. **Do not broadcast an unexpectedly large DataFrame**: it can cause driver/executor memory pressure.

### Other ways to reduce shuffle

- **Filter and select early:** Read only required rows and columns.
- **Avoid `groupByKey` for aggregation-heavy RDD tasks:** Prefer reduction/combiner patterns such as `reduceByKey`, where appropriate.
- **Avoid gratuitous** `distinct()`, `orderBy()`, `repartition()`, and wide joins.
- **Check join keys and data types:** Prevent accidental row multiplication and implicit casts.
- **Handle skew:** Identify heavily repeated keys; consider AQE skew handling, pre-aggregation, or carefully designed salting.
- **Bucketed tables:** Can help select compatible Spark table-join patterns in specific deployments, but benefit depends on table/catalog support and optimizer behavior; **do not treat bucketing as a blanket recommendation**.

### Basic bucketing syntax (where supported)

```python
(
    df.write
    .mode("overwrite")
    .bucketBy(8, "customer_id")
    .sortBy("customer_id")
    .saveAsTable("bucketed_orders")
)
```

Bucketing requires saving a table with appropriate support. It is not a general file-output option, and it is unrelated to Databricks Delta `ZORDER` or liquid clustering.

## 7. File formats, file sizes, and pruning

| Format | Best used for | Performance considerations |
|---|---|---|
| CSV / JSON | Data exchange, ingestion, debugging | Text parsing; larger storage/scan overhead |
| Parquet | Analytics and large-scale reads | Columnar, compression, predicate pushdown, column pruning |
| ORC | Columnar analytics | Compression and column pruning; common with Hive ecosystems |
| Avro | Row-oriented records, interchange | Good schema support; not interchangeable with Parquet's columnar reads |

```python
# Read only required columns and rows where possible.
from pyspark.sql.functions import col

subset = (
    spark.read.parquet("/data/orders/")
    .select("order_id", "customer_id", "amount")
    .filter(col("amount") > 100)
)
```

**File and task sizing tips:**

- Avoid millions of tiny source/output files.
- Take advantage of Parquet/ORC column pruning and predicate pushdown.
- Use reasonable output partition counts; avoid `coalesce(1)` for large production outputs.
- Storage directory partitioning (`partitionBy`) helps when queries filter on **low/moderate-cardinality** partition keys, but too many distinct partition values create many directories/files.

**Boundary:** Delta Lake is a separate table format/library on top of Spark, not a built-in Spark-only optimization. Delta-specific maintenance belongs in the Databricks companion guide.

## 8. Caching and persistence

Cache an intermediate DataFrame **when it is expensive to recompute and reused several times**.

```python
from pyspark import StorageLevel

filtered = df.filter("status = 'ACTIVE'").persist(StorageLevel.MEMORY_AND_DISK)
filtered.count()  # Trigger materialization.

summary1 = filtered.groupBy("region").count()
summary2 = filtered.groupBy("category").count()

# Actions consume summaries here...
filtered.unpersist()
```

- `cache()` uses the DataFrame API's default persistence level; inspect actual version behavior.
- Caching **consumes memory** and may cause spilling/eviction; avoid caching one-use data.
- Cache is **not** the same as **checkpointing**, which truncates a lineage dependency and is useful for fault recovery/very long lineage.

## 9. Avoiding expensive UDFs

Prefer Spark SQL's built-in expressions: Spark can optimize these using Catalyst and its execution engine.

```python
from pyspark.sql import functions as F

# Preferred: native Spark functions.
df_clean = df.withColumn("email_normalized", F.lower(F.trim(F.col("email"))))
```

**Important correction:** A Python UDF does **not** simply "get converted to Java binaries." Standard Python UDFs often introduce a Python/JVM serialization boundary and reduce optimizer visibility. **Pandas/Arrow vectorized UDFs** can be faster for suitable work, but still may be slower than native expressions. Scala/Java UDFs avoid the Python process boundary but are not automatically more optimizable than built-ins.

**Interview answer:** Use built-in Spark SQL functions first; only introduce a UDF when functionality is unavailable, then benchmark the implementation.

## 10. Serialization and memory tuning

For object-heavy **RDD** workloads, Kryo can be faster and more compact than Java object serialization.

```properties
spark.serializer org.apache.spark.serializer.KryoSerializer
```

Set the above before starting the application. For custom Java/Scala classes, registering Kryo classes can help.

**Nuance:** Spark SQL/DataFrame processing uses optimized internal binary representations; changing the object serializer is **not automatically a large win for SQL/DataFrame workloads**. Avro is primarily a data serialization/file format, not a drop-in replacement for `spark.serializer`.

Other checks:

- Look for **GC time** and **spill to disk** on the Executors/Stages pages.
- Reduce the rows/columns read and shuffled before increasing memory.
- Size executor memory overhead properly for Python and off-heap usage.
- Avoid `collect()` for large results.

## 11. Statistics and query plans

```python
# Physical and logical plans; useful for diagnosing joins and scans.
df.explain(True)
df.explain(mode="formatted")
```

Inspect for:

- `Exchange` or shuffle boundaries.
- `BroadcastHashJoin` vs `SortMergeJoin`.
- `FileScan` / `BatchScan` with pushed filters and pruned columns.
- `AdaptiveSparkPlan` when AQE applies.

Depending on your catalog and Spark version, collecting table statistics can improve planner decisions:

```sql
ANALYZE TABLE sales COMPUTE STATISTICS;
ANALYZE TABLE sales COMPUTE STATISTICS FOR COLUMNS customer_id;
```

These commands need a supported catalog/table and appropriate permissions.

## 12. Spark UI, event logs, and troubleshooting

### Live Spark UI

Default URL: `http://<driver-host>:4040`. Additional applications on the same host may use `4041`, `4042`, and so on. Managed platforms may provide a UI link instead of direct host access.

| UI page | What to inspect |
|---|---|
| Jobs | Duration, job status, stages, failed jobs |
| Stages | Task distribution, shuffle bytes, input/output, spill, skew, stragglers |
| SQL / SQL-DataFrame | Query operators and adaptive plans (when applicable) |
| Storage | Cached datasets and their sizes |
| Environment | Effective explicitly supplied Spark properties |
| Executors | Active executors, cores, tasks, memory, GC and related metrics |

**Tasks are normally inspected within the Stages page**, not a universal stand-alone "Tasks" tab.

### Event logs and Spark History Server

Set these **before** launching an application:

```properties
spark.eventLog.enabled true
spark.eventLog.dir hdfs:///shared/spark-event-logs
```

Use a durable, shared location available to Spark and the History Server. A driver-local `file:///...` directory is suitable only when the History Server can access it. History Server commonly runs on port `18080`.

### Symptoms -> likely causes

| Symptom | Investigate |
|---|---|
| A few tasks take far longer than others | Data skew, uneven partition sizes, slow nodes |
| Large shuffle read/write | Join strategy, aggregates, sorts, repartitions |
| Lots of spill | Executor memory, partition sizes, too many concurrent tasks |
| Many very short tasks | Excessive partitions, too many small files |
| Low CPU with slow stages | Remote I/O, source throttling, insufficient parallelism |
| Driver OOM | `collect()`, large results, too much driver-side metadata |
| Executor failures | OOM, container limits, data skew, node health |

## 13. How to inspect executors, cores, and logs

### How many executors/cores are available?

1. Open **Spark UI -> Executors**: inspect active executors and per-executor cores.
2. Look at **Environment** to check configured cores, executor limits, and dynamic allocation properties.
3. Cross-check the resource manager (YARN / Kubernetes / standalone), because available/allocated resources can change while jobs run.

For Kubernetes-based Spark:

```bash
kubectl get pods -n your-namespace
kubectl describe pod your-executor-pod -n your-namespace
```

### How do I check Spark logs?

- **Local / client mode:** Driver output is often visible in the submitting terminal or application log.
- **Spark Standalone:** Worker logs are commonly under `$SPARK_HOME/work` on worker nodes; exact paths vary.
- **YARN:** Use YARN ResourceManager / application logs or `yarn logs -applicationId <application-id>`.
- **Kubernetes:** Inspect driver and executor pods.

```bash
kubectl get pods -n your-namespace
kubectl logs your-driver-pod -n your-namespace
kubectl logs your-executor-pod -n your-namespace
```

- **Spark UI -> Executors:** Depending on the cluster manager, stdout/stderr links may be available.
- **Spark event logs** capture UI/metrics events; they are **not the same thing as full driver/executor stdout and stderr logs**.

## 14. Interview questions and answers

**Q1. How do you approach a slow Spark job?**  
Check Spark UI and `explain()`; identify the slowest stage, shuffle, spills, skew, and executor utilization; then tune one bottleneck and measure again.

**Q2. What is Dynamic Allocation?**  
Spark adds or removes executors according to demand, within cluster resource limits. Shuffle data must remain available after executor removal.

**Q3. `spark.default.parallelism` vs `spark.sql.shuffle.partitions`?**  
The former is primarily an RDD default; the latter controls SQL/DataFrame shuffle partition count. AQE can adjust post-shuffle partitions.

**Q4. What does AQE do?**  
Re-optimizes SQL execution at runtime using observed statistics; can coalesce shuffle partitions, handle skew, and change join strategy.

**Q5. When is a broadcast join useful?**  
When one join side is small enough to replicate to executors, avoiding expensive distributed shuffle joins. Validate memory and size.

**Q6. `repartition()` vs `coalesce()`?**  
`repartition` generally performs a shuffle and can increase/decrease partitions; `coalesce` usually reduces partitions without a full shuffle.

**Q7. Should every DataFrame be cached?**  
No. Cache only data that is reused enough to offset caching cost and memory pressure.

**Q8. Why are Python UDFs sometimes slower?**  
They can add Python/JVM serialization costs and hide logic from the Catalyst optimizer. Built-in expressions are preferred.

**Q9. What causes data skew?**  
Uneven key distribution makes some tasks much larger. Fix using AQE, better key selection, pre-aggregation, or careful salting.

**Q10. How do you recognize a shuffle?**  
Look for `Exchange` operators in plans and shuffle read/write in the Spark UI Stages page.

## 15. One-page checklist

- [ ] Baseline runtime, shuffle, spills, and stage/task distribution.
- [ ] Check cluster capacity; size driver, executor memory, cores, and overhead appropriately.
- [ ] Evaluate Spark Dynamic Allocation **with supported shuffle preservation**.
- [ ] Check `spark.sql.shuffle.partitions`; do not confuse it with `spark.default.parallelism`.
- [ ] Keep AQE enabled unless investigation shows a specific issue.
- [ ] Filter/project early; use Parquet/ORC and file/partition pruning.
- [ ] Broadcast truly small join sides when beneficial.
- [ ] Check skew; avoid unnecessary wide transformations.
- [ ] Adjust `repartition()` / `coalesce()` only with evidence.
- [ ] Cache only expensive, repeatedly used datasets; `unpersist()` when finished.
- [ ] Prefer built-in functions over UDFs.
- [ ] Review query plan, Spark UI, full application logs, and History Server event logs.
- [ ] Benchmark before and after each tuning change.

## 16. Official references

- [Apache Spark configuration](https://spark.apache.org/docs/latest/configuration.html)
- [Apache Spark job scheduling and dynamic allocation](https://spark.apache.org/docs/latest/job-scheduling.html)
- [Apache Spark SQL performance tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html)
- [Apache Spark tuning guide](https://spark.apache.org/docs/latest/tuning.html)
- [Apache Spark monitoring and History Server](https://spark.apache.org/docs/latest/monitoring.html)
- [Apache Spark SQL hints](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-hints.html)

---

**Final interview takeaway:** Spark performance tuning means *diagnose bottlenecks first* and then optimize **execution plans, shuffles/joins, partition sizes, data format, resource sizing, caching, and cluster utilization**. No single config guarantees better performance.
