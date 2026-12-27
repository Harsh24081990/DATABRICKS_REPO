### ✅ Difference between `repartition()` and `coalesce()` in Spark:

| Feature     | `repartition()`                                        | `coalesce()`                                        |
| ----------- | ------------------------------------------------------ | --------------------------------------------------- |
| Purpose     | Increase **or** decrease partitions                    | Mainly used to **reduce** partitions                |
| Shuffle     | **Full shuffle** of data                               | **Avoids full shuffle**, does narrow transformation |
| Performance | Slower (due to full shuffle)                           | Faster (limited movement of data)                   |
| Use Case    | When increasing partitions or need balanced partitions | When reducing partitions efficiently                |
| Example     | `df.repartition(10)`                                   | `df.coalesce(2)`                                    |

---

### 🧠 In Short:

* Use `**repartition()**` for **scaling up** or rebalancing.
* Use `**coalesce()**` to **scale down** partitions **without full shuffle** (better for performance).
