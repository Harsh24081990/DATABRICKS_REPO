
![image](https://github.com/user-attachments/assets/b6e81b6b-5332-47cf-8ea1-6709ad745f2c)

![image](https://github.com/user-attachments/assets/4ee1db3e-aabb-4770-af54-60731335d438)

![image](https://github.com/user-attachments/assets/16cc4d71-7d1e-4d94-88e4-eba4cb716788)

https://www.youtube.com/watch?v=4JP0XqsjwCI&list=PLgPb8HXOGtsT2uUaujhsFBNENhXVbI0ro&index=1

- **On heap** : Used by the JVM for storing Spark objects (e.g., RDDs, DataFrames).
- **Off heap** : Used directly by spark and executor OS. Mab be used for storing larger datasets. 

------------------------

## Logical execution plan Vs Physical execution plan:-

- Logical plan: It is essentially a blueprint for the operations, and it's not concerned with how they will be executed. A logical plan represents the abstract, high-level description of the operations to be performed on the data.

- The physical plan is what will eventually be executed on the cluster. Spark can generate multiple physical plans for a query and will choose the most efficient one based on various factors like cost (e.g., the number of shuffle operations or data movements required). <br>
<br>
Cost-based optimization: Spark uses a cost-based optimizer (CBO) that can choose between different physical plans by considering their execution costs.

### **Key Differences**:

| Aspect              | Logical Plan                                       | Physical Plan                                      |
|---------------------|----------------------------------------------------|---------------------------------------------------|
| **Nature**          | High-level, abstract operations                    | Concrete, detailed execution strategy             |
| **Focus**           | What operations are to be done                     | How operations are to be executed (including resource distribution) |
| **Optimization**    | Initially unoptimized; optimized by Catalyst       | Chosen from among multiple options based on cost and execution strategy |
| **Level of Detail** | Does not specify execution details like shuffling or partitioning | Specifies physical details like the algorithm for join, whether data needs to be shuffled, etc. |
| **Example**         | Filter operation followed by a select              | Execution strategies like a hash join or sort merge join |

-----------------------------------------------------------------


