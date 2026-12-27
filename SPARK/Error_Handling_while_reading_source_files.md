These are the options  (**modes**) in Databricks (and generally in Spark) for handling corrupt or unexpected records when reading files like CSV/JSON/Parquet.

**1️⃣ PERMISSIVE** *(default)*

* Loads all valid records. Does not fail the job. 
* Corrupt records are put in a special column **`_corrupt_record`**.
* **_corrupt_record** column automatically added in the dataframe if there is/are any bad records present in source file.
* bad records can be saved in desired path using **`.option("badRecordsPath", "path/to/save")`** while reading from source.
*     - Note: if you use badRecordsPath, you cannot explicitly set mode.
      - Spark automatically treats it as PERMISSIVE when badRecordsPath is set.

**2️⃣ DROPMALFORMED**

* Skips rows that don’t match the schema.
* All valid rows that match the schema are loaded into the DataFrame.
* Invalid rows are **completely ignored** (not loaded anywhere).

**3️⃣ FAILFAST**

* Stops reading immediately when a corrupt record is found.
* Throws an exception without reading further.
* No records are loaded.
* bad records can be saved in desired path using `.option("badRecordsPath", "path/to/save")` while reading from source. 

---------------------------------------------

## Note:
- Only PERMISSIVE mode can create the _corrupt_record column in the DataFrame.
- DROPMALFORMED → just skips bad rows, no _corrupt_record.
- FAILFAST → stops immediately, no DataFrame created, no _corrupt_record.
- .option("badRecordsPath", "...") works with PERMISSIVE and FAILFAST modes, but not with DROPMALFORMED.
- Here **badRecordsPath** is case sensitive unlike other options. 
---------------------------------------------


# Example :-
```
{"id": 1, "name": "Alice"}
{"id": 2, "name": "Bob"}
{"id": "three", "name": "Charlie"}  # malformed: id should be number
{"id": 4, "name": "David"}
```
```python
from pyspark.sql.types import StructType, StructField, IntegerType, StringType


file = "dbfs:/FileStore/emp.json"

schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("_corrupt_record", StringType(), True)
])


df = spark.read.format("json")\
            .option("header", "false")\
            .option("inferSchema", "false")\
            .schema(schema)\
            .option("mode", "PERMISSIVE")\                 # No need to use (not allowed) when using "badRecordsPath" option. 
            .option("badRecordsPath", "/tmp/bad_records")  # save bad rows here
            .load(file)

df.show(truncate=False)
```

```
+----+-------+----------------------------------+
|id  |name   |_corrupt_record                   |
+----+-------+----------------------------------+
|1   |Alice  |null                              |
|2   |Bob    |null                              |
|null|Charlie|{"id": "three", "name": "Charlie"}|
|4   |David  |null                              |
+----+-------+----------------------------------+
```
```python
df_ok = df.where(df._corrupt_record.isNull()).drop("_corrupt_record")
df_ok.show()
```
```
+---+-----+
| id| name|
+---+-----+
|  1|Alice|
|  2|  Bob|
|  4|David|
+---+-----+
```
