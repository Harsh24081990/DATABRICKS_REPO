## what is the cluster and data size in your project ?

In our project, the Spark cluster is configured with 12 nodes, each with 16 CPUs and 64 GB of memory. This cluster configuration is suitable for handling both batch and streaming workloads. We typically scale the cluster size based on the type of job we are running. For instance, during peak periods or resource-intensive tasks, we may scale up to 20 nodes to ensure optimal performance and minimize job completion times.

As for the data size, we are dealing with approximately 100 TB of data, which is stored across ADLS for scalability and ease of access. The data is primarily structured, consisting of transaction records, user logs, and event data from various sources, including web applications and sensors. We typically run ETL jobs for data cleaning, aggregation, and transformation, and these jobs are performed in parallel across the cluster to process the data efficiently.

For example, when processing large-scale batch jobs, the cluster size is dynamically adjusted to handle up to 10 TB of data per day. In real-time data streaming use cases, we scale the resources dynamically to handle incoming data at rates of 1–2 TB per day with low-latency processing.


### Key Details:
- **Cluster size**: 12 nodes (expandable to 20 for peak workloads). --> 1 executor per node (default). so total 1 master and 11 worker/slave (executor) nodes. 
- **Resources per node**: 16 CPUs and 64 GB of memory. --> Each executor can have 4 cores (of 4 CPU and 16 GB RAM)
- **Data size**: 100 TB (with potential to scale).
- **Data type**: Transaction logs, user data, sensor data (structured).
- **Storage**: Data stored in ADLS gen2.
- **Use cases**: Batch jobs (10 TB/day) and real-time streaming (1–2 TB/day).

**Note** : 1. Here 64 GB is the RAM, the memory that each node in the Spark cluster has. This memory is used for Spark's in-memory processing, which is crucial for performance. The disk (Cloud storage service) will be separate from the cluster (processing resource) and is huge in size and mostly scalable. 
it is separate from the compute resources in the Spark cluster. The Spark cluster nodes access data stored in ADLS Gen2 over the network, but the storage itself resides outside the cluster memory (RAM). The cluster memory is used for processing data in memory during computation, while ADLS Gen2 serves as the storage layer for your data.
2. 12-20 nodes are intended for production, where the system handles large datasets and mission-critical processing.
Dev and UAT environments typically use smaller clusters (3-5 nodes) to develop, test, and validate features.
3. Databricks URLs are typically different for Dev, UAT, and Prod environments.
Each environment has its own workspace to isolate resources and control access.

--------------------------------------------------------------
## Cross question : the 100 TB mentioned here is the daily data size or monthly or it's fixed size in your project ?
The **100 TB** mentioned in the example refers to the **total data size** that the project is handling, not the daily or monthly data size. It represents the **aggregate size of the data stored** in the system at a given time. 

To clarify further:
- **100 TB** is the total data size across all the datasets in the project, which is stored in **Azure Data Lake Storage (ADLS Gen2)**.
- **Daily or monthly data size** would depend on the data ingestion rate. For example, the daily data size might be **10 TB/day**, while monthly data size could be around **300 TB**, depending on the project's data flow and frequency.

-----------------------------------------------------------------------------
## To handle all the data mentioned above, total how many ADF pipelines you have in your project ? and what is the frequencies ? give sample answer with exact data ?
Total pipelines: 60 ADF pipelines.
- 50 batch pipelines (daily/monthly execution, 10 TB data processed each day/ 80 TB monthly).
- 10 real-time pipelines (continuous, 1-2 TB data processed daily).
Frequency:
- Batch pipelines: Daily/monthly (e.g., scheduled overnight).
- Real-time pipelines: Continuous (triggered by events, running 24/7).
---------------------------------------------------------------------------------
### In the first response you mentioned that cluster size can be scaled up from 10 nodes to 20 nodes . How you do that and what is the use case when you used that in your project ? give exact scenario and steps ? (Take reference as you are working in a project which deals with the claims and loan data of a bank)

Here’s a sample answer that explains how and when to scale up a Spark cluster, using the context of working with **claims and loan data** of a bank:

---
**"In our project, which handles the processing of large-scale claims and loan data for a bank, we use **Azure Databricks** (or **Azure HDInsight**) for running Apache Spark. The cluster size can be scaled dynamically based on the data processing requirements, especially when dealing with large volumes of data during high-demand periods. For example, we typically run a Spark cluster with **10 nodes**, but during specific use cases or heavy workloads, we scale it up to **20 nodes** to ensure the processing job completes efficiently without compromising on performance.**

### **Use Case for Scaling Up:**
One particular scenario where we scaled the cluster was during the **monthly loan processing and claims reporting**. We need to aggregate and process large amounts of loan and claims data, which typically grows to around **10 TB of data per day** during the monthly batch processing. This includes:
- **Loan applications** from customers (structured data like application forms, loan approval statuses, etc.).
- **Claims data** that needs aggregation and validation, such as processing claim amounts, approvals, and claims history (semi-structured and structured data).

### **Steps Taken to Scale the Cluster:**
1. **Identifying High Processing Demand**: We recognize that when we need to process a month's worth of claims data and loan applications (around 10 TB), the workload becomes intensive, especially for aggregation tasks and applying business rules for fraud detection, loan validation, and interest calculations.
   
2. **Scaling Up the Cluster**:
   - In Azure Databricks, we configured **autoscaling** for the cluster to automatically increase the number of nodes when the processing job requires more compute resources. For our case, when the data volume increases beyond normal processing capacity, **autoscaling** kicks in and the cluster automatically expands from **10 nodes to 20 nodes**.
   - We also manually scale up the cluster before critical jobs. Using **Azure Databricks**’s **cluster management UI**, we can increase the number of nodes from 10 to 20 nodes by modifying the configuration settings.
   
   **Steps in Azure Databricks**:
   - Navigate to the **Clusters** page.
   - Choose the active cluster and click **Edit**.
   - In the **Node Type and Size** section, increase the **worker nodes** count from 10 to 20.
   - Save the configuration and restart the cluster.

3. **Execution of Heavy Jobs**: Once the cluster size is increased, we rerun our ETL jobs to process claims and loan data. These jobs involve complex operations like:
   - **Data cleansing**: Removing duplicates, handling missing values, and ensuring data consistency.
   - **Data transformation**: Aggregating loan approvals by region, calculating outstanding amounts, and performing fraud analysis.
   - **Report generation**: Creating reports on loan approval rates, claims statistics, and fraud detection indicators.
---

# Databricks specific answer (cluster configuration):-
https://github.com/Harsh24081990/databricks/blob/main/Cluster_configuration_databricks.md

--------

