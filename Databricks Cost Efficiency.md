# Databricks Cost Efficiency

## Agenda
1. Intro to CCTO
2. Cost vs Performance in Databricks
3. Types of Databricks Compute
4. Important Configurations
5. Cluster Configuration Examples
6. Which VM Should You Use?
7. Photon Cont.
8. Example Optimization
9. Helpful Links

---

## What does CCTO do?
* **CCTO = Cloud Cost Transparency & Optimization**
* Our focus is on optimizing cloud spend (primarily in Databricks' UDAP workspace)
  * Utilize tools like Unravel and Cloudability
  * Since July, we've delivered over $1.5 Million in annualized savings in UDAP
* We also support operational work for platforms such as:
  * Azure Synapse
  * Prefect
* Our goal is to expand our impact by continuing to optimize UDAP and scaling our efforts across other large Databricks workspaces

---

## Cost vs Performance in Databricks
* **The Problem**
  * Cloud compute costs are rising as workloads scale in Databricks.
  * Clusters often remain idle after jobs finish, leading to unnecessary spend.
  * Over-provisioning resources for performance can waste budget.
  * Under-provisioning can slow jobs and impact SLAs.
  * Lack of clarity on cluster types (interactive vs job) causes inefficiencies.
  * Photon and configuration choices are underutilized, leaving performance gains on the table.
* **Why This Matters to You**
  * Your Teams run predictable jobs and ad-hoc analysis. Each needing different strategies.
  * Balancing cost and performance is critical for scaling analytics without overspending.
  * Automation can reduce manual intervention and optimize resource usage.

---

## Types of Databricks Compute

| Compute Type | Description | Your Use Cases |
| :--- | :--- | :--- |
| **All-purpose compute** | On-demand, scalable compute used to run your Lakeflow Jobs and notebooks. | Notebooks to generate CSVs.<br>Development and iterative analysis |
| **Job compute** | Provisioned compute used to run automated jobs. The scheduler automatically creates a job compute whenever a job is configured to run and terminates when the job is complete.<br>**Note:** when scheduling jobs, select “New Job Cluster” to use job compute | Pipelines to generate catalogs for Power BI reports<br><br>Read HSA Mbr and CWHH Tables (daily)<br>CWHH Humana ADT Dashboard (daily)<br>CWHH FMC Data Pipeline (daily) |

### Other Compute Types

| Compute Type | Description |
| :--- | :--- |
| **Instance pools** | Compute with idle, ready-to-use instances, used to reduce start and autoscaling times. Can be provisioned using the UI, CLI, or REST API. |
| **Classic SQL warehouses** | Used to run SQL commands on data objects in the SQL editor or interactive notebooks. Can be provisioned using the UI, CLI, or REST API. |

---

## Important Configurations
* **Worker/Driver Node Type**
  * Driver: Coordinates tasks and manages metadata (Python code runs on the driver only).
  * Workers: Execute tasks in parallel (When you distribute your workload with Spark, all the distributed processing happens on worker nodes)
* **Autoscaling**
  * Helps optimize cost by scaling down when idle and scaling up for heavy workloads.
  * Generally, you would always want autoscaling enabled
* **Photon**
  * A high-performance query engine optimized for Spark SQL. Improves speed for SQL and Delta workloads.
  * Can increase the cost of a job by over 100% (with no speed increase) if photon is enabled and job is not properly parallelized
* **Auto Termination**
  * Automatically shuts down clusters after a set idle time. Prevents unnecessary costs from forgotten clusters.
  * Best practice: set a reasonable timeout (e.g., 20–60 minutes).

---

## Cluster Configuration Examples

### 1. CWHH Humana ADT Dashboard
* **Job Style:** Consistent code, scheduled daily
* **Compute Type:** Job Compute – scheduled job, cost-efficient
* **Auto Termination:** Not needed (job compute auto-terminates)
* **Autoscaling:** Enabled (min 1, max ~8; adjust if needed)
* **Photon:** Disabled (Python-heavy, minimal Spark)

### 2. Notebooks to Generate CSVs
* **Job Style:** Development & iterative analysis
* **Compute Type:** All-Purpose Cluster – ideal for interactive work and debugging
* **Auto Termination:** Higher than 15–20 min (avoid interruptions), keep <60 min
* **Autoscaling:** Enabled (min 1, max ~8; adjust if needed)
* **Photon:** Disabled (Python-heavy, little Spark)

### 3. Stars Gap Metrics
* **Job Style:** Consistent code, triggered ad-hoc
* **Compute Type:** Job Compute – runs only when triggered, avoids idle cost
* **Auto Termination:** Not needed (job compute auto-terminates)
* **Autoscaling:** Enabled (min 1, max ~8; increase max if workers are bottleneck)
* **Photon:** Disabled (mostly Python, minimal Spark)

---

## Which VM Should You Use?

| VM Family | Key Characteristics | Your Use Cases |
| :--- | :--- | :--- |
| **L-Series (L8s, L16s, L32s)** | High local SSD storage, good for I/O-heavy workloads.<br><br>Commonly used for: ETL jobs, caching, workloads needing fast disk access. | Generating large CSVs for Power BI, jobs that process big datasets with lots of disk operations |
| **D-Series (D4s, D8s, D16s, D32s)** | Balanced CPU-to-memory ratio, general-purpose compute.<br><br>Commonly used for: Standard Spark workloads, light ML, SQL queries. | Power BI data prep notebooks, standard Spark transformations, scheduled jobs that run in under a few hours, light ML for actuarial models |
| **Dds-Series** | Same as D-Series but with disk encryption and premium storage.<br><br>Commonly used for: Workloads requiring fast disk. | Projects needing premium SSD storage and disk encryption |

---

## Photon Cont.
* When used incorrectly, photon can over double the cost of compute with no performance Improvements
* **What is Driver Contention?**
  * When most of your code runs on the driver
  * Caused by lack of spark usage and pure python code
  * Heavy operations: Using actions like `.collect()` or `.toPandas()`
* **When to use Photon**
  * SQL-heavy workloads
  * ETL pipelines using Delta Lake
* **When NOT to use Photon**
  * Pure python code (driver contention)
  * Very small datasets where the overhead of Photon doesn't justify the gain

---

## Example Optimization

| Old Configuration | | New Configuration |
| :--- | :---: | :--- |
| • Driver/worker: L16s_v2/L16s_v2<br>• Photon: Enabled<br>• Auto Termination: 60 min. | → | • Driver/worker: L8s_v2/D4s_v5<br>• Photon: Disabled<br>• Auto Termination: 20 min. |

* **Why these changes could be made:**
  * Driver/Worker: Over provisioned
  * Photon: Driver Contention
  * Auto Termination: Minimal testing/developing
* **These Simple changes resulted in:**
  * Reducing the cost per run by over 80%
  * Little impact to job speed
  * ~$25,000/year savings

---

## Helpful Links
* Data, Analytics, Reporting, and Low Code Technologies - UD&AP Databricks - Databricks Cluster Compute Recommendations
* Compute configuration reference - Azure Databricks | Microsoft Learn
* Databricks Workflow Bottlenecks.docx
* https://go/udapcosts