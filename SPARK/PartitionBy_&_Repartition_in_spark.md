In PySpark, `partitionBy()`**&#x20;is used while writing a DataFrame to storage (disk/cloud storage)**. It organizes data into separate folders based on the values of one or more columns.

It does **not** just partition data in memory.

### **1. Example of&#x20;**`partitionBy()`

Suppose you have this DataFrame:

| emp_id | name  | department |
| ------ | ----- | ---------- |
| 1      | Amit  | IT         |
| 2      | Rahul | HR         |
| 3      | Priya | IT         |
| 4      | Neha  | Finance    |
| 5      | Ravi  | HR         |

You write it using:

```
df.write \
  .format("parquet") \
  .partitionBy("department") \
  .mode("overwrite") \
  .save("/mnt/employees")
```

### **2. How data is stored**

**employees/**

department=IT/

part-00000.parquet

department=HR/

part-00001.parquet

department=Finance/

part-00002.parquet

Illustrative folder structure; Spark may create multiple files within each folder.

Here, Spark saves the data to storage in separate directories based on the department value.

### **3. Difference between&#x20;**`partitionBy()`**&#x20;and&#x20;**`repartition()`

This is important for Spark interviews.

| Feature        | `partitionBy()`                        | `repartition()`                          |
| -------------- | -------------------------------------- | ---------------------------------------- |
| Purpose        | Organizes output data by column values | Redistributes Spark data into partitions |
| Used with      | DataFrameWriter                        | DataFrame                                |
| Output         | Directory-based partitions in storage  | New logical Spark partitions             |
| Shuffling      | May involve shuffle during writing     | Causes shuffle                           |
| Saves to disk? | Yes, when the write executes           | No, not by itself                        |

Example:

```
# Redistribute data into 4 Spark partitions
df2 = df.repartition(4)
# Save data to storage, partitioned by department
df2.write.partitionBy("department").parquet("/mnt/employees")
```

`repartition(4)` creates 4 logical Spark partitions when executed, but it doesn't save them permanently.

`partitionBy("department")` organizes the written files into folders based on department values.

### **4. Why use&#x20;**`partitionBy()`**?**

The biggest advantage is **partition pruning**.

For example:

```
df = spark.read.parquet("/mnt/employees")
df.filter("department = 'IT'").show()
```

Spark can read only the `department=IT` directory instead of scanning all departments, improving query performance.

This is especially useful for large datasets partitioned by columns such as `year`, `month`, or `date`.

**Interview takeaway:** `partitionBy()` is a DataFrameWriter method that physically organizes output files in storage based on column values, whereas `repartition()` redistributes data across logical Spark partitions during processing.

One additional point: `partitionBy()` does not mean each department gets exactly one file. A department folder may contain multiple Parquet files.
