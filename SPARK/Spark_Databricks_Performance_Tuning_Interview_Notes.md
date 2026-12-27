# Databricks Performance Tuning - Interview Notes

> **Scope:** Databricks workloads (especially Azure Databricks), including Spark/SQL execution, classic vs serverless compute, Delta Lake, and Unity Catalog.
>
> **Last reviewed:** December 2026 | **Audience:** Data Engineering interviews and practical optimization
>
> **Companion document:** [Apache Spark Performance Tuning - Interview Notes](Spark_Performance_Tuning_Interview_Notes.md)

## Contents

1. [How Databricks tuning differs from Apache Spark](#1-how-databricks-tuning-differs-from-apache-spark)
2. [Compute selection and autoscaling](#2-compute-selection-and-autoscaling)
3. [Photon and runtime selection](#3-photon-and-runtime-selection)
4. [Adaptive Query Execution and shuffle partitions](#4-adaptive-query-execution-and-shuffle-partitions)
5. [Join optimization, skew, and data pruning](#5-join-optimization-skew-and-data-pruning)
6. [Delta Lake file optimization](#6-delta-lake-file-optimization)
7. [Liquid Clustering vs partitions vs Z-Ordering](#7-liquid-clustering-vs-partitions-vs-z-ordering)
8. [Unity Catalog managed tables and predictive optimization](#8-unity-catalog-managed-tables-and-predictive-optimization)
9. [Statistics and Cost-Based Optimization](#9-statistics-and-cost-based-optimization)
10. [Caching, transformations, and UDFs](#10-caching-transformations-and-udfs)
11. [MERGE, writes, streaming, and schema evolution](#11-merge-writes-streaming-and-schema-evolution)
12. [Monitoring and debugging in Databricks](#12-monitoring-and-debugging-in-databricks)
13. [Free Edition practice notes](#13-free-edition-practice-notes)
14. [Interview questions and answers](#14-interview-questions-and-answers)
15. [Performance tuning checklist](#15-performance-tuning-checklist)
16. [Official references](#16-official-references)

---

## 1. How Databricks tuning differs from Apache Spark

Databricks runs Spark-based workloads but adds managed compute, an optimized runtime, Photon, Delta Lake optimizations, Unity Catalog integration, and automatic maintenance.

| Topic | Open-source Spark | Databricks recommendation |
|---|---|---|
| Scale executor count | `spark.dynamicAllocation.enabled` where supported | **Databricks autoscaling** for classic compute; managed scaling on serverless |
| AQE | `spark.sql.adaptive.enabled` | AQE enabled by default; Databricks-specific optimizer features |
| Shuffle partitions | `spark.sql.shuffle.partitions` integer | Can use `spark.sql.shuffle.partitions=auto` for auto-optimized shuffle |
| Columnar file format | Parquet/ORC | Delta Lake tables typically preferred for transactional lakehouse workloads |
| Native execution | Spark JVM execution | **Photon** acceleration for supported operations |
| Table layout | Partitioning/bucketing where appropriate | **Liquid Clustering** recommended for new tables |
| Small-file maintenance | Custom output tuning and maintenance | `OPTIMIZE`, optimized writes, auto compaction, predictive optimization |
| Query inspection | Spark UI and `explain()` | Spark UI, SQL query profile, query history, and `explain()` |

**Core principle:** Prefer supported built-in optimizations before introducing low-level Spark configuration overrides.

## 2. Compute selection and autoscaling

### Classic compute

For classic Databricks compute (where your workspace allows cluster creation):

1. Go to **Compute**.
2. Create or edit a classic compute resource.
3. Under its performance/worker settings, enable **Autoscaling**.
4. Set **Min workers** and **Max workers** (example: 2 to 8).
5. Select a suitable node type and save.

Databricks adjusts the number of **worker nodes**, and manages the executor lifecycle. It does **not** necessarily scale instantly, and performance gains depend on task parallelism and provisionable capacity.

**Do not use the open-source setting below on Databricks classic compute:**

```properties
# Do not configure this for Databricks classic autoscaling.
spark.dynamicAllocation.enabled true
```

Databricks documents Spark Dynamic Allocation properties as unsupported on classic compute and warns of conflicting scaling behavior. Use the Databricks autoscaling setting instead.

### Serverless compute

- Databricks manages provisioning, resource sizing, and scaling.
- You generally cannot choose individual worker counts, executor cores, or cloud VM types.
- Focus on SQL/PySpark logic, table layout, file sizes, and query profile instead.

### Driver and workers in classic compute

- Choose an appropriate **driver node type** for planning, metadata, and results.
- Choose worker types and autoscaling range based on CPU, memory, shuffle, and concurrency.
- Avoid oversizing by default. Compare runtime **and cost** under equivalent workloads.
- Prefer **job compute** to long-running all-purpose compute for scheduled jobs where suitable.

**Interview answer:** Apache Spark Dynamic Allocation changes executors; Databricks classic Autoscaling changes worker capacity and manages executors at the platform level.

## 3. Photon and runtime selection

**Photon** is Databricks' vectorized execution engine that accelerates supported SQL/DataFrame operations (for example filters, scans, joins, and aggregations).

- On serverless compute and SQL warehouses, Photon is enabled by the platform.
- On classic compute, check the **Use Photon Acceleration** option; modern UI-created resources may enable it by default, whereas API-created resources may need explicit `runtime_engine=PHOTON`.
- Use a supported, current Databricks Runtime, preferably an appropriate LTS version for production stability.
- Not every operator or UDF is accelerated by Photon. Look for execution/fallback behavior in the query profile.

**Interview answer:** Photon speeds up supported query operations, but does not replace good joins, file layout, and partitioning decisions.

## 4. Adaptive Query Execution and shuffle partitions

Databricks **AQE is enabled by default**, so manual activation is usually unnecessary.

Benefits include:

- Coalescing post-shuffle partitions.
- Switching join strategies using actual runtime statistics.
- Improving skewed join processing.

### Verify current configuration

```python
# Inspect effective Spark settings where supported by compute type.
print(spark.conf.get("spark.databricks.optimizer.adaptive.enabled"))
print(spark.conf.get("spark.sql.shuffle.partitions"))
```

### Auto-optimized shuffle (Databricks-specific)

```python
# Supported Databricks setting; do not copy this 'auto' value
# into generic Apache Spark without checking compatibility.
spark.conf.set("spark.sql.shuffle.partitions", "auto")
```

**Important:** This is **not** the same thing as autoscaling cluster nodes. Avoid blindly overriding AQE defaults; compare job metrics before and after.

**Streaming caution:** Do not change `spark.sql.shuffle.partitions` between restarts that reuse the same Structured Streaming checkpoint; Spark/Databricks impose stateful-query constraints.

## 5. Join optimization, skew, and data pruning

### Use built-in functions and broadcast small tables

```python
from pyspark.sql import functions as F

orders_small_columns = orders.select("order_id", "customer_id", "amount")
customers_needed = customers.select("customer_id", "segment")

joined = orders_small_columns.join(
    F.broadcast(customers_needed),
    "customer_id",
    "inner",
)

joined.explain("formatted")
```

- Use **broadcast** only when one side is actually small enough; the optimizer may already select it.
- Filter early and select only required columns.
- Inspect high-cardinality join keys and skew; use AQE, pre-aggregation, or careful salting where appropriate.
- Avoid needless `repartition()`, `distinct()`, wide sorts, and repeated scans.
- Make sure the optimizer can use **Delta statistics and data skipping**.

### Data skipping and pruning

Delta tables store statistics that help Databricks skip files not matching a filter. Efficient layout improves this:

```sql
SELECT customer_id, amount
FROM main.analytics.orders
WHERE customer_id = 1001;
```

With a suitable clustering layout and statistics, fewer files need to be scanned. **Partition pruning** applies to traditionally partitioned tables; **data skipping** applies through file-level statistics.

## 6. Delta Lake file optimization

Small files increase metadata and scan overhead. Databricks provides several ways to manage file layout:

| Technique | Purpose | When to use |
|---|---|---|
| Optimized writes | Better output file sizing during writes | Often enabled automatically for supported operations |
| Auto compaction | Combines small files after certain writes | Where enabled/supported; useful for legacy/external tables |
| `OPTIMIZE` | Compacts/reorganizes files | When maintenance is not already handled automatically |
| Predictive optimization | Automatically runs maintenance on eligible UC managed tables | Preferred where available |

### Compact a Delta table

```sql
OPTIMIZE main.analytics.orders;
```

For a table with **liquid clustering**, `OPTIMIZE` also organizes files according to clustering keys.

### Python Delta API

```python
from delta.tables import DeltaTable

table = DeltaTable.forName(spark, "main.analytics.orders")
table.optimize().executeCompaction()
```

**Do not schedule `OPTIMIZE` blindly for every table:** On eligible Unity Catalog managed tables, predictive optimization may already handle it. Maintenance consumes compute and should be balanced against benefits.

### Output file-count caution

When **optimized writes** is enabled, Databricks recommends **not** using `df.coalesce(n)` or `df.repartition(n)` immediately before a write just to force file counts; it may interfere with automatic write optimization.

## 7. Liquid Clustering vs partitions vs Z-Ordering

**Current recommendation:** Use **Liquid Clustering** for new Databricks tables when supported. It replaces older table-layout approaches based on static partitioning and Z-Ordering.

| Layout technique | Description | Guidance |
|---|---|---|
| Static partitioning (`PARTITIONED BY`) | Writes directory-level partitions, e.g., date | Still relevant for existing/legacy tables; avoid very high-cardinality partition keys |
| Z-Ordering (`OPTIMIZE ... ZORDER BY`) | Co-locates related column values in files | Valid for **non-liquid-clustered** Delta tables, especially legacy workloads |
| Liquid Clustering (`CLUSTER BY`) | Organizes files using clustering keys without static partition directories | Recommended for new tables |
| Automatic Liquid Clustering (`CLUSTER BY AUTO`) | Databricks selects keys from workload patterns | Prefer for eligible **Unity Catalog managed tables** with predictive optimization |

### Manually clustered new table

```sql
CREATE TABLE main.analytics.orders_clustered (
  order_id BIGINT,
  customer_id BIGINT,
  order_date DATE,
  amount DECIMAL(12, 2)
)
USING DELTA
CLUSTER BY (customer_id);

OPTIMIZE main.analytics.orders_clustered;
```

### Automatic Liquid Clustering (eligible environments)

```sql
CREATE TABLE main.analytics.orders_auto (
  order_id BIGINT,
  customer_id BIGINT,
  order_date DATE,
  amount DECIMAL(12, 2)
)
USING DELTA
CLUSTER BY AUTO;
```

Automatic clustering requires supported runtime/Unity Catalog/predictive optimization capabilities. **Do not assume it is available on every workspace or edition.**

### Older Delta tables: Z-Ordering

```sql
-- Only on Delta tables WITHOUT liquid clustering.
OPTIMIZE main.analytics.orders_legacy
ZORDER BY (customer_id);
```

Correct Python syntax:

```python
from delta.tables import DeltaTable

legacy = DeltaTable.forName(spark, "main.analytics.orders_legacy")
legacy.optimize().executeZOrderBy("customer_id")
```

**Incorrect:** `deltaTable.optimize().zOrderBy(...)` is not the supported Delta Python API.

**Cannot combine:** Liquid Clustering and `ZORDER` on the same table. ZORDER is not the recommendation for new tables. Do not use high-cardinality columns as **static directory partitions** just because you filter on them; Liquid Clustering is better suited for many such cases.

## 8. Unity Catalog managed tables and predictive optimization

For new Databricks workloads, prefer **Unity Catalog managed tables** where governance, platform, and project requirements allow.

**Predictive optimization**, where enabled and supported, automatically runs or manages operations such as:

- `OPTIMIZE`: file layout and compaction.
- `VACUUM`: remove unreferenced old data files, subject to retention rules.
- `ANALYZE`: optimizer statistics.

It is documented as enabled by default for eligible accounts, but requires supported plan/region and **Unity Catalog managed tables**. It does not automatically maintain all external or legacy Hive metastore tables.

```sql
-- Check relevant table metadata and properties.
DESCRIBE TABLE EXTENDED main.analytics.orders;
DESCRIBE DETAIL main.analytics.orders;
```

```sql
-- Example: explicitly enable for a table, if permitted and supported.
ALTER TABLE main.analytics.orders ENABLE PREDICTIVE OPTIMIZATION;
```

**Cost caveat:** Predictive optimization uses compute resources. Automation reduces maintenance effort, but it is not inherently free.

## 9. Statistics and Cost-Based Optimization

Catalyst / cost-based optimization works best when the optimizer knows table and column statistics.

```sql
-- For supported tables/catalogs where manual stats maintenance is needed:
ANALYZE TABLE main.analytics.orders COMPUTE STATISTICS;
ANALYZE TABLE main.analytics.orders COMPUTE STATISTICS FOR COLUMNS customer_id;
```

When predictive optimization is managing a UC table, manual `ANALYZE` may not be needed. Focus on **fresh statistics**, **data skipping**, and healthy plans rather than assuming CBO alone fixes every workload.

```python
spark.table("main.analytics.orders").explain("formatted")
```

## 10. Caching, transformations, and UDFs

### DataFrame cache

```python
from pyspark import StorageLevel

active = orders.filter("status = 'ACTIVE'").persist(StorageLevel.MEMORY_AND_DISK)
active.count()  # Materialize.

# Run multiple downstream actions using active...
active.unpersist()
```

Cache only reused, expensive intermediates. Do not fill cluster memory with unnecessary cached data.

### Disk cache vs DataFrame cache

- **Disk cache** (where supported) automatically caches remote Parquet/Delta file blocks on local worker storage.
- **DataFrame `.cache()`** persists computed data for the Spark application.
- These are distinct mechanisms; availability and behavior differ by compute type.

### Prefer native expressions

```python
from pyspark.sql import functions as F

clean = orders.withColumn("country", F.upper(F.trim(F.col("country"))))
```

Native Spark SQL functions are generally preferable to ordinary Python UDFs. If a UDF is required, benchmark alternatives such as vectorized Pandas UDFs and evaluate Photon compatibility.

## 11. MERGE, writes, streaming, and schema evolution

### Optimize incremental writes and MERGE

- Avoid creating large numbers of tiny files in frequent micro-batches.
- Use selective predicates in reads and `MERGE` where logically valid.
- Maintain useful table layout/statistics for pruning.
- Inspect whether `MERGE` scans most of the target table.
- Default optimized writes, auto compaction, and other optimizations depend on operation/runtime/table type.

### Structured Streaming

- Use appropriate trigger intervals and input-size limits to balance latency and overhead.
- Check state growth, shuffle, input backlog, batch duration, and watermarks where appropriate.
- Configure a **reliable, persistent checkpoint location** and avoid incompatible state/query changes when restarting from the same checkpoint.
- Do not confuse **streaming checkpointing** (recovery/state) with **performance tuning**; it may add overhead but is essential for correct recovery.

### Schema evolution is NOT a generic performance tuning method

Schema evolution makes controlled schema changes possible; it doesn't inherently make queries faster.

**Recommended: enable per write operation when needed**:

```python
(
    incoming_df.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable("main.analytics.orders")
)
```

For supported SQL `MERGE` operations:

```sql
MERGE WITH SCHEMA EVOLUTION INTO main.analytics.target AS t
USING main.analytics.source AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

**Legacy session-wide setting (not recommended for most production use):**

```sql
SET spark.databricks.delta.schema.autoMerge.enabled = true;
```

Use per-operation controls to avoid unintended schema changes.

**Related personal reference:** [Schema Evolution in Delta Lake Tables](https://github.com/Harsh24081990/databricks/blob/main/Schema_Evolution_in_Delta_Lake_tables.md)

## 12. Monitoring and debugging in Databricks

### Classic compute: Spark UI

1. Open **Compute** and select the relevant compute resource.
2. Open its **Spark UI**.
3. Review Jobs -> Stages / SQL -> Executors -> Environment, depending on the problem.
4. Inspect task skew, input size, shuffle read/write, spilling, and executor/GC utilization.

### Databricks SQL: Query Profile

For SQL warehouse queries, inspect the **Query Profile** and its operator DAG. Look for:

- Expensive scans or unexpectedly high rows scanned.
- Join strategy, shuffle, and data skew.
- Expensive aggregation/sort operators.
- Runtime/memory pressure and unexpected full-table scans.

Availability/entry points differ by compute and workload. Serverless users should rely on supported query/job details rather than assuming direct host/port `4040` access.

### Explain and describe

```python
spark.table("main.analytics.orders").explain("formatted")
```

```sql
EXPLAIN FORMATTED
SELECT customer_id, SUM(amount)
FROM main.analytics.orders
GROUP BY customer_id;

DESCRIBE DETAIL main.analytics.orders;
DESCRIBE HISTORY main.analytics.orders;
```

**General debugging flow:** Identify the slow query -> inspect its plan and largest stage/operator -> check data read, shuffle, spills, skew, CPU and memory -> test one change -> remeasure both performance and compute cost.

## 13. Free Edition practice notes

**Databricks Free Edition** provides **serverless-only compute**, with no custom worker-node or classic cluster configuration. In Free Edition:

- **You can practice:** `explain()`, joins, AQE inspection where supported, DataFrame partition behavior, SQL, and Delta operations permitted by the edition.
- **You cannot practice by configuring:** Classic cluster worker types, min/max classic Autoscaling workers, or manually sizing executor nodes.
- **Availability varies:** Some advanced optimization and governance features depend on region, SKU, permissions, runtime, or edition. Check whether a command/property is supported before running it.
- **Costs:** Free Edition has usage quotas rather than pay-as-you-go classic cluster controls.

For interview preparation, distinguish what you have *configured in a paid/classic environment* from what you have *studied or exercised in Free Edition*.

## 14. Interview questions and answers

**Q1. Is Spark Dynamic Allocation enabled in Databricks?**  
Databricks uses its own autoscaling. On classic compute, configure Databricks Autoscaling rather than `spark.dynamicAllocation.enabled`. On serverless, scaling is platform managed.

**Q2. Is AQE enabled by default?**  
Yes, Databricks AQE is enabled by default. It helps coalesce partitions, adapt join strategies, and mitigate skew.

**Q3. What is Photon?**  
An optimized vectorized engine that accelerates supported SQL/DataFrame processing; it does not optimize every operator or UDF.

**Q4. Why use Delta Lake instead of plain Parquet tables?**  
Delta builds on Parquet with transaction logs, ACID operations, schema controls, and Databricks table-level optimization features.

**Q5. What does `OPTIMIZE` do?**  
Compacts and/or reorganizes table files to improve scan efficiency. With Liquid Clustering, it also organizes data by clustering keys.

**Q6. Partitioning vs Z-Ordering vs Liquid Clustering?**  
Partitioning uses directory layout, Z-Ordering co-locates values in files, and Liquid Clustering is the recommended modern Databricks table-layout approach for new tables.

**Q7. Can Liquid Clustering and ZORDER be combined?**  
No. Use one appropriate table-layout approach; `ZORDER` is for eligible non-liquid-clustered Delta tables.

**Q8. What is predictive optimization?**  
Automatic table maintenance for eligible Unity Catalog managed tables, including `OPTIMIZE`, `VACUUM`, and `ANALYZE`.

**Q9. Is schema evolution a performance feature?**  
No. It is for controlled schema changes. Prefer write-scoped `mergeSchema` or `WITH SCHEMA EVOLUTION` over blanket session-wide autoMerge.

**Q10. How do you fix a slow Databricks job?**  
Review Spark UI/SQL Query Profile and execution plan, then examine file layout, skipped data, skew, shuffle, Photon support, AQE behavior, and compute sizing before measuring a targeted improvement.

## 15. Performance tuning checklist

- [ ] Confirm classic, SQL warehouse, or serverless compute before recommending settings.
- [ ] Use Databricks Autoscaling on classic compute; **do not enable Spark Dynamic Allocation**.
- [ ] Verify Photon and supported recent Runtime.
- [ ] Keep AQE defaults unless the plan/profiling identifies a specific issue.
- [ ] Evaluate `spark.sql.shuffle.partitions=auto` where supported.
- [ ] Project/filter early; use native built-ins and sensible joins.
- [ ] Check skew and broadcast only truly small tables.
- [ ] Prefer Unity Catalog managed tables for new workloads where suitable.
- [ ] Prefer Liquid Clustering / automatic Liquid Clustering for eligible new tables.
- [ ] Use `OPTIMIZE` deliberately; avoid duplicating predictive optimization work.
- [ ] Keep table statistics useful for optimizer and data skipping.
- [ ] Avoid too many small files; understand optimized writes and auto compaction.
- [ ] Do not treat schema evolution as speed tuning.
- [ ] Use Spark UI / Query Profile / `EXPLAIN` and compare before vs after.
- [ ] Include **DBU/compute cost** alongside duration when evaluating improvements.

## 16. Official references

- [Azure Databricks compute configuration and Autoscaling](https://learn.microsoft.com/en-us/azure/databricks/compute/configure)
- [Databricks unsupported Spark configuration properties](https://docs.databricks.com/aws/en/spark/conf)
- [Databricks AQE](https://learn.microsoft.com/en-us/azure/databricks/optimizations/aqe)
- [Databricks Photon](https://learn.microsoft.com/en-us/azure/databricks/compute/photon)
- [Databricks optimization recommendations](https://learn.microsoft.com/en-us/azure/databricks/optimizations/)
- [Databricks Liquid Clustering](https://learn.microsoft.com/en-us/azure/databricks/tables/clustering)
- [Databricks automatic Liquid Clustering](https://learn.microsoft.com/en-us/azure/databricks/tables/automatic-liquid-clustering)
- [Databricks OPTIMIZE](https://learn.microsoft.com/en-us/azure/databricks/delta/optimize)
- [Delta Lake Python API](https://docs.delta.io/api/latest/python/spark/)
- [Databricks file size / auto compaction / optimized writes](https://learn.microsoft.com/en-us/azure/databricks/tables/tune-file-size)
- [Predictive optimization](https://learn.microsoft.com/en-us/azure/databricks/optimizations/predictive-optimization)
- [Delta schema evolution](https://learn.microsoft.com/en-us/azure/databricks/delta/update-schema)
- [Diagnose issues with Databricks Spark UI](https://learn.microsoft.com/en-us/azure/databricks/optimizations/spark-ui-guide/)
- [Databricks SQL Query Profile](https://learn.microsoft.com/en-us/azure/databricks/sql/user/queries/query-profile)
- [Databricks Free Edition limitations](https://learn.microsoft.com/en-us/azure/databricks/getting-started/free-edition-limitations)

---

**Final interview takeaway:** Databricks tuning starts with good Spark transformations and query plans, then adds **Autoscaling, Photon, AQE, Delta file maintenance, modern table layout (Liquid Clustering), Unity Catalog statistics, and predictive optimization**. Measure **runtime and cost**, not just configuration values.
