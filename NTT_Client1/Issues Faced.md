# Issues faced

**Date:** Tuesday, December 22, 2026 | 11:39 AM

---

## 1. Databricks Delta Table Schema Mismatch

A schema mismatch detected when writing to the Delta table (Table ID: `1cd5f83f-5e33-43af-94a7-698e6350934a`).
To enable schema migration using `DataFrameWriter` or `DataStreamWriter`, please set:

```python
.option("mergeSchema", "true")
```

To overwrite your schema or change partitioning, please set:

```python
.option("overwriteSchema", "true")
```

---

## 2. Oracle to Databricks `DATE` Datatype Migration

Oracle EDW table were having the datatype as `date` for one of the columns.
Oracle `date` type can save the values in date and date+timestamp format as well.

But in Databricks `date` datatype can save only date values (not the timestamp).
So when we are migrating any on-prem table to Databricks, we need to make sure:

- Either create the Databricks table with `timestamp` datatype
- Or convert the Oracle date column value to date only (truncate the timestamp part if there is any)

Otherwise, we will get the below error:
> `Failed to merge fields 'AS_OF_MTH_DATE' and 'as_of_mth_date' SQLSTATE: 22005 in target table.`

---

## 3. Error: `ORA14400`: Inserted partition key does not match to any partition

*(We used to get this error very frequently)*

I created one custom script (PL/SQL) which checks for the latest partition based on the given `table_name`, `schema_name`, and `partition_name_initials`... and if the last partition is less than `current_month + 12`, then the script creates the next 12 months partition for that table.

```sql
SELECT SUBSTR(MAX(partition_name), -6)
INTO v_existing_part_value
FROM all_tab_partitions
WHERE table_owner = v_table_owner 
  AND table_name = v_partition_table_name;
```

**Steps:**
1. `DECLARE` 3 variables: `table_name`, `schema_name`, and `partition_name_initials` with required values.
2. `LOOP`:
```sql
ALTER TABLE ADD PARTITION <partition_name> VALUES LESS THAN (...);
```

---

## 4. ERROR: `ORA11100`: Partition bound must collate higher than that of the last partition

This comes when some user accidentally dropped the older partition (other than last one) to delete that month of data. Then while trying to recreate this partition we get this error.

To avoid this issue, we should never drop the older partitions. If the aim is to delete the data only, then we can **truncate** the partition.

To fix this issue, we can do 2 things:
1. Either we can drop all the partitions which are greater than the deleted one (which is not the best way), **OR**
2. We can split the very next partition (next to deleted one) so that it can merge both the months in one partition.

> **Note:** Data is not recovered after recreating the partition; either load it from the source table or ask the DBA to restore it with the backup which was taken before deletion.

> **Note:** Also, it's important to rebuild the indexes after dropping and recreating partitions, otherwise the index becomes unusable.