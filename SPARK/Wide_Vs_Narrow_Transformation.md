### ✅ **Narrow vs Wide Transformations in Spark**

| Type          | Narrow Transformation          | Wide Transformation                     |
| ------------- | ------------------------------ | --------------------------------------- |
| Data Movement | No shuffling across partitions | Requires data shuffle across partitions |
| Dependency    | One-to-one                     | Many-to-one or many-to-many             |
| Performance   | Faster                         | Slower (due to shuffle)                 |

---

Here’s the list of Narrow and Wide transformations in PySpark.
---

### ✅ **Narrow Transformations (No Shuffle)**

| Transformation         | Description                              | Syntax Example                                     |
| ---------------------- | ---------------------------------------- | -------------------------------------------------- |
| `select()`             | Select specific columns                  | `df.select("col1", "col2")`                        |
| `filter()` / `where()` | Filter rows based on condition           | `df.filter(df.age > 30)` or `df.where("age > 30")` |
| `withColumn()`         | Add or modify column                     | `df.withColumn("new_col", df.col1 + 1)`            |
| `drop()`               | Drop column(s)                           | `df.drop("col1", "col2")`                          |
| `map()` *(RDD)*        | Transform each row                       | `rdd.map(lambda x: x + 1)`                         |
| `union()`              | Combine two DataFrames (same schema)     | `df1.union(df2)`                                   |
| `limit()`              | Return limited number of rows            | `df.limit(100)`                                    |
| `sample()`             | Random sample of data                    | `df.sample(withReplacement=False, fraction=0.1)`   |
| `coalesce()`           | Reduce number of partitions (no shuffle) | `df.coalesce(2)`                                   |

---

### ✅ **Wide Transformations (Causes Shuffle)**

| Transformation           | Description                            | Syntax Example                                     |
| ------------------------ | -------------------------------------- | -------------------------------------------------- |
| `groupBy()`              | Group rows for aggregation             | `df.groupBy("dept").agg({"salary": "avg"})`        |
| `orderBy()` / `sort()`   | Sorts data globally                    | `df.orderBy("age")` or `df.sort(df.salary.desc())` |
| `distinct()`             | Removes duplicate rows                 | `df.distinct()`                                    |
| `dropDuplicates()`       | Removes duplicates by selected columns | `df.dropDuplicates(["col1", "col2"])`              |
| `join()`                 | Joins two DataFrames                   | `df1.join(df2, df1.id == df2.id, "inner")`         |
| `repartition()`          | Re-distributes rows across partitions  | `df.repartition(5)`                                |
| `reduceByKey()` *(RDD)*  | Aggregates values by key               | `rdd.reduceByKey(lambda x, y: x + y)`              |
| `combineByKey()` *(RDD)* | Custom aggregation by key              | `rdd.combineByKey(...)`                            |

---

### ⚠️ Transformation Depends on Context
❓Is count() wide or narrow?
It depends on what's before it:

df.count() after a filter/map → Narrow

df.groupBy("col").count() → Wide (due to shuffle)

So:

Simple count() = narrow

groupBy().count() = wide

---

Clarification:
✅ count() is always an action — it triggers execution and returns a number.

But the DAG (execution plan) that precedes it can involve narrow or wide transformations.

So:
df.count() → Action, but the underlying plan (e.g., just reading + filtering) involves narrow transformations only.

df.groupBy("dept").count() → Action, but the groupBy() is a wide transformation (involves shuffle) before the count() is applied.

---

## complete list of Actions and Transformations:

<img width="1690" height="822" alt="image" src="https://github.com/user-attachments/assets/bed1868f-fcb1-4691-930d-d6f5400c9be5" />

---


