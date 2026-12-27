They are related but **not the same** ✅

### 🔹 DAG (Directed Acyclic Graph)

* Built **at the job level** in Spark.
* Represents the **execution plan** of your transformations (map, filter, join, etc.).
* Optimizer (Catalyst) + Scheduler use DAG to decide **how tasks will run in stages**.
* Used mainly during **job execution**.

### 🔹 Lineage

* Built **at the RDD/DataFrame level**.
* Stores the **logical history** of how a dataset was derived from its sources (e.g., `df2 = df1.filter().map()` → lineage = df2 depends on df1 with filter + map).
* If a partition is lost, Spark can **recompute that data** from lineage.
* Used mainly for **fault recovery**.

👉 Difference in one line:

* **DAG = execution plan for a job** (how to run).
* **Lineage = dependency chain of datasets** (how to recompute if lost).

Do you want me to give a **small PySpark example** showing DAG vs lineage?
