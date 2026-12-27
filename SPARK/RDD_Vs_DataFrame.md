## Why data frames are faster than RDD in term of performance ?
## Ans : 
### Data Frame :
- DF provide users to work with a table kind of structure which have the rows and columns. 
- DataFrames take the advantage of spark internal optimizations that are not available for RDDs.
- DFs are optimized by the **Catalyst Optimizer**, which automatically applies several optimizations to the query execution plan (like **predicate pushdown, column pruning**, etc.)
- DataFrames uses **Tungsten Execution Engine**. It an engine which is a low-level execution engine in Spark, which optimizes memory and CPU usage.
- DataFrames use a **columnar format** for processing and storage, which is more efficient for analytical queries (like aggregation and filtering). Operations on DataFrames can access only the relevant columns instead of scanning the entire dataset, improving performance.
- In most use cases, DataFrames can outperform RDDs significantly, particularly for queries that involve SQL-like operations (e.g., filtering, aggregation, joins).
- RDDs operate on **row-based** data, which is less efficient than the columnar format used by DataFrames, particularly for analytical operations where only a subset of columns is needed.
-----------------------------------------
### RDD :
- It's a Low-Level API: Provides a more granular control over data manipulation and transformation.
- It uses different context for various usecases like: SparkContext, SQLContext, HiveContext, StreamingContext, GraphXContext, MLlib Context.
- **RDDs** are only recommended when working with some legacy system and when fine-grained control over data transformations is required or for low-level operations that are not available in the higher-level APIs.
- Example : any legacy code where the functions like ReduceByKey and GropuByKey were used. 

##### Note : In Spark 2.0+, SparkSession (Used in DataFrames) has replaced the SQLContext, HiveContext, and integrates with other APIs to provide a unified interface.
-----------------------------------------
