Pyspark Interview Questions - salting and bucketing !

Interviewer: Can you explain how you handled data skewness in PySpark?

Candidate: Yes, I used techniques like salting and bucketing to handle data skewness.

Interviewer: Can you provide more details on salting?

Candidate: Salting involves adding a random value to the skewed column to distribute the data more evenly. Here's an example:

```
from pyspark.sql.functions import col, hash, concat

# Salting
df = df.withColumn("salted_column", concat(col("skewed_column"), hash(col("random_value"))))
```

In this example, we're concatenating the skewed column with a hashed random value to create a new salted column.

Interviewer: And what about bucketing?

Candidate: Bucketing involves dividing the data into smaller partitions based on the salted column. Here's an example:

```
from pyspark.sql.functions import col, bucket

# Bucketing
df = df.repartition(100, col("salted_column")).bucketBy(100, "salted_column")
```

In this example, we're repartitioning the data into 100 partitions based on the salted column, and then bucketing the data into 100 buckets.

Interviewer: How does this help with data skewness?

Candidate: By salting and bucketing the data, we're distributing the skewed data more evenly across the partitions, which can improve performance and reduce data skewness.
