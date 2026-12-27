# Spark Query Execution Flow, Catalyst Optimizer & AQE

**Azure Databricks (paid/production) | Senior Data Engineer interview notes | Updated: December 2026**

> **Scope:** Spark SQL and DataFrame workloads in Azure Databricks. RDD execution follows related scheduling concepts, but does not use the same Catalyst SQL/DataFrame query planning pipeline. Exact physical plans vary by Databricks Runtime, Photon support, query, statistics, and compute type.

## 1. Interview overview: What happens when a Spark query runs?

A **Databricks notebook or Lakeflow Job task** starts code on compute managed by Databricks. Spark prepares and optimizes a query plan; when an **action** needs results, the **driver** schedules distributed tasks on **executors**. **AQE** may improve the physical plan during execution.

```text
Databricks task / notebook / Spark application
       |
       v
Driver: SparkSession + SparkContext
       |
       +-- SQL / DataFrame transformations
       |        |
       |        v
       |   Parsed / Unresolved Logical Plan
       |        |
       |        v
       |   Analyzer + Catalog / Unity Catalog metadata
       |        |
       |        v
       |   Resolved (Analyzed) Logical Plan
       |        |
       |        v
       |   Catalyst Optimizer
       |        |
       |        v
       |   Optimized Logical Plan
       |        |
       |        v
       |   Physical Planning / Strategy Selection
       |        |
       |        v
       |   Selected Physical Plan
       |        |
Action (show, count, write, collect, etc.) triggers work
       |
       v
Driver: DAG Scheduler -> stages (often split at shuffles)
       |
       v
Task Scheduler -> tasks run on executors
       |
       +-- AQE can re-optimize using runtime statistics
       +-- Photon can accelerate supported physical operators
       |
       v
Output: Delta/ADLS writes, aggregates, or small results to driver
```

**Important nuance:** Some parsing, analysis, and optimization can occur before an action (for example, when requesting `EXPLAIN`). The diagram is a conceptual sequence, not a guarantee that every step waits until the action. Also, **cluster provisioning/executor allocation is not a step that happens only after physical plan selection**; Databricks provisions and manages compute separately.

## 2. Job submission and driver

- **Standalone Spark:** `spark-submit` can start a Spark application.
- **Azure Databricks:** A notebook, Python task, SQL task, or Lakeflow Job can run on classic jobs compute or supported serverless compute. You normally do **not** need to execute `spark-submit` yourself.
- **Driver:** Coordinates the Spark application, maintains `SparkSession`/`SparkContext`, plans queries, schedules jobs/stages/tasks, and tracks executor progress.
- **Workers / executors:** On classic Spark compute, executors are JVM processes on worker nodes, with CPU/memory resources, that run tasks and may cache/shuffle data. PySpark tasks can also use Python worker processes.
- **Resource management:** Azure Databricks manages underlying compute provisioning. The general Apache Spark architecture can use Standalone, YARN, or Kubernetes; do not present YARN/Mesos as the standard Azure Databricks cluster manager.

### Three different meanings of "job"

| Term | Meaning |
|---|---|
| **Lakeflow Job / Databricks Job** | Orchestrates notebook, Python, SQL, pipeline, and other tasks; can schedule and retry them. |
| **Spark application** | Driver plus executors for a running Spark context. |
| **Spark job** | A distributed computation initiated by an action; Spark breaks it into stages and tasks. A single Databricks Job task can cause multiple Spark jobs. |

## 3. Logical plans: parse, analyze, optimize

### 3.1 Parsed / unresolved logical plan

Spark parses a SQL statement (or constructs a plan from DataFrame transformations) into logical operators such as **Scan, Filter, Project, Join, Aggregate**. At this stage, references to tables and attributes might not yet be resolved.

**Example SQL:**

```sql
SELECT policy_id, SUM(claim_amount) AS total_amount
FROM insurance.silver.claims
WHERE claim_status = 'APPROVED'
GROUP BY policy_id;
```

The unresolved plan conceptually represents: **read claims -> filter approved -> group by policy -> sum claim amount**. It is **not yet the DAG of Spark execution stages**.

### 3.2 Analyzer + catalog lookup -> resolved logical plan

The **Analyzer** resolves table names, columns, functions, and data types and validates the query. It uses metadata from the applicable catalog, including **Unity Catalog** for UC-governed tables. Resolution can also involve temporary views, built-in functions, and other registered objects.

The result is the **analyzed (resolved) logical plan**. If a referenced column is missing or a type is invalid, analysis can fail.

### 3.3 Catalyst Optimizer -> optimized logical plan

**Catalyst** is Spark SQL's query optimization framework. It applies **rule-based transformations** and may use **statistics/cost-based optimization (CBO)** to improve planning. Typical optimizations include:

| Optimization | Simple definition | Example |
|---|---|---|
| **Predicate pushdown** | Move filters closer to scans; where supported, push filters into the data source. | Read only rows satisfying `claim_status = 'APPROVED'`. |
| **Column pruning** | Keep only columns needed by downstream operations. | Avoid reading `customer_address` if not selected or used. |
| **Constant folding** | Precompute expressions containing constants. | `2 + 3` becomes `5` during optimization. |
| **Projection/filter simplification** | Remove or combine unnecessary expressions. | Eliminate an unused column or redundant filter. |
| **Join optimization / CBO** | Use available size/distribution statistics to help choose join order and strategies. | Prefer an efficient plan for a large fact table plus small dimensions. |
| **Partition pruning / data skipping** | Reduce files/partitions read where predicates and layout allow it. | Skip irrelevant Delta files for a selective filter. |

**Distinction:** A filter present in a physical scan does not mean every file format or connector supports the same level of filter pushdown. Partition pruning, Delta file skipping, and predicate pushdown are related but not identical mechanisms.

### 3.4 Optimized logical plan

This is still a plan of **what** Spark should compute, after logical optimization. It does **not** yet fully specify concrete algorithms, exchanges, and execution operators.

## 4. Physical planning: how Spark will execute

Spark converts the optimized logical plan into one or more candidate **physical plans** and selects a suitable strategy using planning rules and, where applicable, estimated costs/statistics.

A physical plan can contain operators such as:

- **FileScan / Scan**: Read Delta or Parquet data.
- **Filter / Project**: Apply conditions and choose columns.
- **HashAggregate / SortAggregate**: Compute aggregates.
- **BroadcastHashJoin / SortMergeJoin**: Perform joins.
- **Exchange**: Redistribute data (shuffle) or broadcast data.

**Do not say** Spark always generates every possible plan and compares all of them with a cost model. Selection combines planning strategies and optimization rules; cost-based decisions depend on statistics and the operation.

| Logical plan | Physical plan |
|---|---|
| **What** needs to be computed | **How** it will be computed |
| Filter, join, aggregate as abstract operators | Scan, broadcast, sort-merge join, shuffle exchange, hash aggregate, etc. |
| Independent of a particular execution strategy | Includes specific execution operators |

## 5. From physical plan to stages and tasks

1. An action such as `count()`, `show()`, `collect()`, or writing a table triggers computation (subject to caching/optimization and API details).
2. The **DAG Scheduler** organizes the work into stages, normally separating stages at **shuffle boundaries**. Narrow operations can be pipelined within a stage.
3. The **Task Scheduler** sends tasks to available executors.
4. Each task works on a partition or partition-related unit of data; parallelism depends on partitions and available execution slots.
5. Executors process data, report status/metrics, shuffle intermediate data when needed, and write outputs or return requested results.

**Results do not always return to the driver.** A `collect()` returns rows to the driver (potentially dangerous for large datasets), while `write.saveAsTable()` typically has executors write data to storage and the driver coordinate completion/commit.

```text
Read files -> Filter -> Project        [Stage A: often pipelined]
                     |
                 Shuffle / Exchange    [stage boundary]
                     |
                 Aggregate             [Stage B]
```

Stage count is **not fixed** by the number of logical operations; joins, shuffles, exchanges, AQE, and the actual selected plan determine stages.

## 6. AQE: Adaptive Query Execution (runtime optimization)

**AQE** starts from the planned physical execution but can **re-optimize it while running**, based on actual statistics from shuffle and broadcast exchanges. Azure Databricks enables AQE by default for eligible batch SQL/DataFrame queries.

| AQE feature | Why it helps |
|---|---|
| **Switch join strategy** | Change a sort-merge join to a broadcast-hash join when runtime size makes that beneficial. |
| **Coalesce post-shuffle partitions** | Merge tiny shuffle partitions to avoid many small tasks. |
| **Skew join handling** | Split unusually large shuffle partitions and balance work in eligible joins. |
| **Empty relation propagation** | Avoid unnecessary work if part of a query is empty. |

**Correction to older notes:** **Dynamic Partition Pruning (DPP)** is not one of AQE's four headline features in Azure Databricks documentation. It is a separate pruning optimization (and **dynamic file pruning** is a Databricks/Delta-specific optimization). These may interact with runtime information, but should not be listed as the core AQE feature set.

**AQE vs Catalyst:** Catalyst mainly optimizes **before execution**; AQE adapts **during execution**. AQE does not replace Catalyst and does **not** generally reorder joins at runtime. AQE's documented supported conditions exclude streaming queries.

To inspect AQE on configurable classic compute:

```python
print(spark.conf.get("spark.databricks.optimizer.adaptive.enabled"))
# Expected default on supported Azure Databricks compute: true
```

For classic compute, leave the default enabled unless performance evidence justifies tuning; serverless manages many Spark settings automatically.

## 7. Photon: the Databricks execution engine

**Photon** is Databricks' native, vectorized **C++ execution engine**. **Catalyst still plans the SQL/DataFrame query**; Photon accelerates **supported physical execution operators** (for example, scans, joins, and aggregations). Unsupported operators can fall back to the standard Spark runtime.

- Available/enabled by default on supported Databricks compute types; **API-created classic clusters/jobs may need explicit `runtime_engine: PHOTON`**.
- Requires no SQL or PySpark code rewrite for supported operations.
- It is **not** a replacement for the driver, Catalyst, or AQE.
- Photon does **not** accelerate all code, especially Python UDFs, RDD APIs, and unsupported stateful streaming operations.

**Spark Engine is not the JRE:** Apache Spark is a distributed computing engine with SQL planning, scheduling, and execution components. The **JVM/JRE** runs its JVM-based components. Photon is an alternative native execution path for supported Spark SQL operators.

## 8. Practical SQL and PySpark examples: see the plans

Assume two Delta tables exist in Unity Catalog:
- `insurance.silver.claims(claim_id, policy_id, claim_amount, claim_status)`
- `insurance.silver.policies(policy_id, policy_type)`

### SQL: show all planning phases

```sql
EXPLAIN EXTENDED
SELECT
    p.policy_type,
    SUM(c.claim_amount) AS approved_claim_amount
FROM insurance.silver.claims AS c
JOIN insurance.silver.policies AS p
    ON c.policy_id = p.policy_id
WHERE c.claim_status = 'APPROVED'
GROUP BY p.policy_type;
```

`EXPLAIN EXTENDED` generally displays the **parsed, analyzed, optimized logical, and physical plans**. Other useful options:

```sql
EXPLAIN FORMATTED
SELECT policy_id, COUNT(*)
FROM insurance.silver.claims
GROUP BY policy_id;

EXPLAIN COST
SELECT policy_id, COUNT(*)
FROM insurance.silver.claims
GROUP BY policy_id;
```

`EXPLAIN COST` can show optimizer estimates **when statistics are available**. `EXPLAIN` describes a planned query; it does **not** process the full query result.

### PySpark: equivalent query and plan

```python
from pyspark.sql import functions as F

claims = spark.table("insurance.silver.claims")
policies = spark.table("insurance.silver.policies")

result = (
    claims.filter(F.col("claim_status") == "APPROVED")
    .join(policies, on="policy_id", how="inner")
    .groupBy("policy_type")
    .agg(F.sum("claim_amount").alias("approved_claim_amount"))
)

result.explain(mode="extended")  # view plans; no full result computation
result.explain(mode="formatted") # physical plan details

result.show()                     # action: execute query and display rows
# Or, in a real ETL job:
# result.write.mode("overwrite").saveAsTable("insurance.gold.approved_claims_by_policy")
```

**What to look for:** Predicate pushed close to scan, columns pruned, chosen join operator (`BroadcastHashJoin` or `SortMergeJoin`), `Exchange` nodes, `HashAggregate`, and `AdaptiveSparkPlan`/AQE changes when applicable. Exact output is version- and workload-dependent.

## 9. Cost-based optimization and statistics

CBO helps planning **when reliable statistics exist**. On Azure Databricks it is enabled by default, but estimates can be poor if statistics are stale or missing. **Predictive Optimization** can maintain `ANALYZE` statistics for eligible Unity Catalog managed tables.

```sql
-- Run manually when statistics need refreshing and maintenance is not automated:
ANALYZE TABLE insurance.silver.claims COMPUTE STATISTICS;

-- More detailed column stats when required:
ANALYZE TABLE insurance.silver.claims
COMPUTE STATISTICS FOR ALL COLUMNS;
```

This is **not AQE**: CBO uses estimates to plan; AQE uses measurements taken **during** eligible query execution.

## 10. How to troubleshoot a slow Azure Databricks job

| Where | What to inspect |
|---|---|
| **`EXPLAIN EXTENDED` / `df.explain()`** | Initial logical/physical plans, unexpected scans, joins, or exchanges. |
| **Spark UI (classic compute)** | Jobs -> Stages -> Tasks; skew, shuffle read/write, spill, failed tasks, executor load. |
| **Query Profile (SQL warehouses / serverless)** | Operator timings, row counts, stage-level behavior, Photon usage, and join/filter cost. |
| **AQE initial vs final plan** | Join switches, coalesced shuffle partitions, skew handling. |
| **Table statistics / data layout** | Missing statistics, tiny files, missing pruning, inappropriate clustering. |

**Production approach:** Observe the bottleneck first; then decide whether to fix file layout (Liquid Clustering/`OPTIMIZE`), statistics, joins, code, or compute sizing. Do not blindly add `repartition()` or broadcast hints.

## 11. Frequently confused concepts (interview checklist)

| Concept | Correct short answer |
|---|---|
| **Unresolved vs resolved plan** | Before vs after Analyzer resolves references and types. |
| **Optimized logical vs physical plan** | Refined **what** to do vs selected **how** to do it. |
| **Logical plan vs stage DAG** | Query operations vs execution stages/tasks; they are **not the same DAG**. |
| **Catalyst vs AQE** | Planning-time optimization vs runtime re-optimization. |
| **CBO vs AQE** | Estimated statistics vs measured runtime statistics. |
| **Photon vs Catalyst** | Native execution engine vs query-planning/optimization framework. |
| **Cluster manager vs driver** | Allocates/manages compute vs plans/schedules Spark tasks. |
| **Databricks Job vs Spark job** | Orchestrated workflow vs distributed work triggered within Spark. |
| **Executor vs worker node** | Process running tasks vs machine/VM hosting executor processes on classic compute. |
| **Predicate pushdown vs dynamic file pruning** | Push a filter towards a scan/source vs skip Delta files using join-derived runtime filters. |

## 12. Interview-ready answer (60-90 seconds)

> In Azure Databricks, a notebook or job task runs code on a driver. For SQL or DataFrame operations, Spark creates a logical plan. The Analyzer resolves columns and tables using catalog metadata, including Unity Catalog, and Catalyst optimizes the analyzed plan using rules such as predicate pushdown, column pruning, and constant folding. With suitable statistics, cost-based optimization also helps choose efficient plans.
>
> Spark then selects a physical plan containing concrete operators such as scans, joins, aggregations, and shuffle exchanges. When an action triggers execution, the driver schedules Spark jobs, stages, and tasks across executors. AQE can adapt the plan during execution using actual shuffle statistics, while Photon accelerates supported operators on Databricks compute.
>
> In production, I inspect EXPLAIN output, the Spark UI, or Query Profile to identify expensive scans, skew, shuffle, spill, and poor join strategies before tuning.

---

## Official references (current concepts; consult your specific Databricks Runtime documentation)

1. [Apache Spark - Cluster Mode Overview](https://spark.apache.org/docs/latest/cluster-overview.html)
2. [Apache Spark - EXPLAIN](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-explain.html)
3. [Azure Databricks - Adaptive Query Execution](https://learn.microsoft.com/en-us/azure/databricks/optimizations/aqe)
4. [Azure Databricks - Cost-Based Optimizer](https://learn.microsoft.com/en-us/azure/databricks/optimizations/cbo)
5. [Azure Databricks - Photon](https://learn.microsoft.com/en-us/azure/databricks/compute/photon)
6. [Azure Databricks - Dynamic File Pruning](https://learn.microsoft.com/en-us/azure/databricks/optimizations/dynamic-file-pruning)
7. [Azure Databricks - Query Profile](https://learn.microsoft.com/en-us/azure/databricks/sql/user/queries/query-profile)
8. [Azure Databricks - Diagnose with Spark UI](https://learn.microsoft.com/en-us/azure/databricks/optimizations/spark-ui-guide/)

*Examples are explanatory and were not executed against a live Databricks workspace.*
