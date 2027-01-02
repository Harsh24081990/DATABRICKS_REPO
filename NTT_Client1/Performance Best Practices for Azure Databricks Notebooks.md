# Performance Best Practices for Azure Databricks notebooks

1. **Avoid cross join implementations.**
   * Using cross join while joining two dataframes create many-to-many relationships and the resulting table will have huge number of unnecessary records. This is costly operation in terms of both execution time and memory usage.

2. **Try to use required columns in the joining conditions.**
   * The condition(s) for joining two dataframes should be selected wisely, otherwise even if it is an inner join, it will mislead to many-to-many relations and it will generate duplicates records, which will expand the execution time.

3. **Try to avoid creating row number implementations with multiple column order by condition.**
   * Method `row_number()` with multiple `orderby` condition is a performance hotspot operation. This is usually implemented when the dataframe has lot of duplicate records and the code needs to filter out only the required records.

4. **Create an intermediate delta lake file to break the lineage and avoid repeated transformation.**
   * There are scenarios where many number of complex transformations are applied on a dataset and the resulting dataframe needs to be used in multiple commands. Since dataframe is lazy loaded, all these actions that uses the dataframe, become costly in terms of performance. To avoid that, write the data to an intermediate delta table and create a new dataframe which reads data from this delta table. In this way the lineage is broken and further commands that uses this dataframe performs better.

5. **Delete/Remove objects which are no longer required in the try block immediately. To handle exception scenarios, the same object shall be deleted/removed in the finally block at the end of the command**
   * Removing unused objects with large data can free up significant amount of memory thus making room for new objects. Deleting/Removing objects inside finally block ensures the objects are deallocated even if there is an exception.

6. **Use partitioning wisely when it is being used while writing the data into intermediate delta lake file.**
   * If the cardinality of a column will be very high, do not use that column for partitioning. For example, if you partition by a column UserID and if there can be 1M distinct user IDs, then that is a bad partitioning strategy.
   * Partitioning the data creates n number of delta lake files. So later when retrieving data, if the filtering columns is not same as the ones used for partitioning, this can cause performance issues.

7. **Try to avoid drop duplicates and distinct methods unless it is really required.**
   * Drop duplicates, distinct operation etc. are performance intensive operations and these need to be avoided if possible.
   * It is better to remove the duplicate records at the source itself so that usage of these methods later can be avoided.
   * Make sure these methods are applied only if duplicate records exist in the dataframe.

8. **If any notebooks have complex business logic and more commands, divide into multiple notebooks based on the lineage.**
   * Do not keep all the complex logic in the same notebook as this can easily create performance issues and it may be difficult to debug.
   * The amount of in-memory data held by the particular notebook during its runtime will be huge particular when the notebook contains high number of transformations.

9. **Count() operation on a dataframe should be avoided it has high processing time**
   * Sometimes `count()` is applied on dataframe to check if data is present in the dataframe. This is unnecessary and time consuming as these can be replaced by just checking the existence of records in dataframe.
   * `Count()` can be taken from intermediate delta table by breaking the lineage, instead of directly reading from dataframe.
   * `Count()` can be faster only If the presiding operations have very little or no transformation steps.

10. **Use only the required columns while working with dataframes**
    * If number of columns is huge, the transformations on the dataframe becomes performance hotspot. So, if a column is not required, do not include that column while creating the dataframe.

11. **Use larger clusters**
    * It’s actually not any more expensive to use a large cluster for a workload than it is to use a smaller one. It’s just faster. Provided if the cluster is charged for the length of the workload.
    * So, if you spin up that two worker cluster and it takes an hour, you’re paying for those workers for the full hour. However, if you spin up a four worker cluster and it takes only half an hour, the cost is actually the same!

12. **Cache dataframe**
    * If a dataframe with large volume of data with complex transformation is being used for multiple actions, then it is better to cache it so that the actions are executed faster. This needs to be used wisely depending on the scenario. Make sure to release the cached object from memory using the `unpersist()` method.

13. **Minimize the number of collect operations on a large dataframe.**
    * When the logic uses the “collect” method to collect a subset of a dataframe or an entire dataframe, Spark must move the dataframe from the distributed worker nodes to the driver node. This can be an expensive operation.
    * It’s best practice to minimize the amount of collect operations if possible or use a smaller subset of the data to collect during data exploration.

14. **Avoid the number of intermediate dataframes**
    * Sometimes data goes through multiple transformations and for these multiple dataframes seems to be used. This needs to be reduced by reusing the same dataframe. This helps with better memory management on the objects.

15. **Eliminate code which is not used**
    * As part of the development there may be certain commands or code logic written to evaluate data. Such code logic may not have relevance to the actual business process and could impact the overall execution time. It is essential to validate for such occurrence and remove the unnecessary code logic.

16. **Use LEFTSEMI JOIN instead of INNER JOIN if only columns from left table are selected**
    * When two tables are inner joined and if there are multiple matches in right table for the left table records, then duplicate records will be produced in the resultant record set. This requires to use `distinct()` statement to remove these duplicates. Since such operations are process intensive, it leads to high execution time. In such scenarios, it is recommended to use LEFTSEMI JOIN if we require to match records from the left table only once for each matching record in the right table.

17. **Avoid withColumn and withColumnRenamed statements**
    * Statements like `withColumn` and `withColumnRenamed` are used to dynamically change/add columns and its data in pyspark dataframes. When using these statements repeatedly or in a chain of calls, this will create new dataframes in memory, which can be a performance bottleneck. Hence it is recommended to use Select statement with multiple columns for such transformations.

18. **Avoid any SQL data definition commands or statements inside the batch process**
    * SQL statements which create objects may cause a performance hit while executing other batch commands. So it is recommended to have a consolidated DDL statements outside the batch process. Such tasks are typically handled ones at the time of deployment.

19. **Pre-process encrypted data in cloud**
    * Storage of data in cloud may require certain data to be encrypted based on the policies. This data is further decrypted / encrypted at the time of batch processing which can be performance intensive operation. When data is expected to be encrypted for further processing, these data can be pre-encrypted and stored before the actual batch processing thus saving time in overall execution. For instance, instead of encrypting the master table’s columns like county code and state code in the batch process, these can be pre-encrypted and used in batch processing.

20. **Avoid using constants in join conditions**
    * Use of constants in join conditional statement will filter the dataframes with all records causing a performance hit. This can be avoided by filtering the constant column in the dataframe before the JOIN statement.

21. **Avoid using trim statement in join conditions**
    * Use of trim statement in join conditional statement will trim out the characters for all the data in the dataframe causing a performance hit. This can be avoided by using the trim statement in the required column(s) in the dataframe before the JOIN statement.

22. **Avoid converting delta tables to SQL views for executing SQL statements**
    * Converting delta tables to SQL views for executing SQL statements is an additional operation causing high execution time. This can be avoided by directly using the `delta.<path_to_delta_table>` for executing SQL statements.

23. **Count() or collect(1) or len(collect(1)) usage increases execution time as the operation is handled by Driver not the worker**
    * Avoid using the above functions for emptiness check.
    * Replace these functions with `isEmpty()`

24. **Cluster create a default shuffle partitions, and it will create slowness while execution high volume of data**
    * Enable auto-shuffle partition using the below commands at the start of the notebook or update in cluster configuration
    * Enable optimizer for adaptive query execution

    ```python
    spark.conf.set("spark.databricks.optimizer.adaptive.enabled","true")
    spark.conf.set("spark.databricks.adaptive.autoOptimizeShuffle.enabled","true")
    ```