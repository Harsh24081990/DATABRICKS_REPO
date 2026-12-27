Here’s a complete list of joins available in spark with explanation, syntax, and example:

---

### ✅ **All Spark Join Types Summary Table**

| Join Type       | Description                                                         | Syntax Example                     | Output Example Description                          |
| --------------- | ------------------------------------------------------------------- | ---------------------------------- | --------------------------------------------------- |
| **Inner Join**  | Returns matching rows from both DataFrames                          | `df1.join(df2, "id", "inner")`     | Rows where `id` exists in both `df1` and `df2`      |
| **Left Outer**  | All rows from left + matched rows from right; NULL for non-matches  | `df1.join(df2, "id", "left")`      | Keeps all rows from `df1`, adds `df2` where matches |
| **Right Outer** | All rows from right + matched rows from left; NULL for non-matches  | `df1.join(df2, "id", "right")`     | Keeps all rows from `df2`, adds `df1` where matches |
| **Full Outer**  | All rows from both, matched where possible, NULLs elsewhere         | `df1.join(df2, "id", "outer")`     | Union of all keys from both sides                   |
| **Left Semi**   | Only rows from left that have a match in right (right side ignored) | `df1.join(df2, "id", "left_semi")` | Filtered rows from `df1` only                       |
| **Left Anti**   | Only rows from left that **don't** have a match in right            | `df1.join(df2, "id", "left_anti")` | Rows in `df1` with no match in `df2`                |
| **Cross Join**  | Cartesian product (all combinations)                                | `df1.crossJoin(df2)`               | Every row in `df1` joined with every row in `df2`   |

---

### 📘 Sample DataFrames

#### df1

```python
+---+-------+
| id|  name |
+---+-------+
| 1 | Alice |
| 2 | Bob   |
| 3 | Carol |
+---+-------+
```

#### df2

```python
+---+--------+
| id| dept   |
+---+--------+
| 1 | HR     |
| 1 | Finance|
| 3 | IT     |
+---+--------+
```

---

### 🔹 1. **Inner Join**

```python
df1.join(df2, "id", "inner")
```

**Result:**

```
+---+-------+--------+
| id| name  | dept   |
+---+-------+--------+
| 1 | Alice | HR     |
| 1 | Alice | Finance|
| 3 | Carol | IT     |
```

---

### 🔹 2. **Left Outer Join**

```python
df1.join(df2, "id", "left")
```

**Result:**

```
+---+-------+--------+
| id| name  | dept   |
+---+-------+--------+
| 1 | Alice | HR     |
| 1 | Alice | Finance|
| 2 | Bob   | null   |
| 3 | Carol | IT     |
```

---

### 🔹 3. **Right Outer Join**

```python
df1.join(df2, "id", "right")
```

**Result:**

```
+---+-------+--------+
| id| name  | dept   |
+---+-------+--------+
| 1 | Alice | HR     |
| 1 | Alice | Finance|
| 3 | Carol | IT     |
```

---

### 🔹 4. **Full Outer Join**

```python
df1.join(df2, "id", "outer")
```

**Result:**

```
+---+-------+--------+
| id| name  | dept   |
+---+-------+--------+
| 1 | Alice | HR     |
| 1 | Alice | Finance|
| 2 | Bob   | null   |
| 3 | Carol | IT     |
```

---

### 🔹 5. **Left Semi Join**

```python
df1.join(df2, "id", "left_semi")
```

**Result:**

```
+---+-------+
| id| name  |
+---+-------+
| 1 | Alice |
| 3 | Carol |
```

---

### 🔹 6. **Left Anti Join**

```python
df1.join(df2, "id", "left_anti")
```

**Result:**

```
+---+------+
| id| name |
+---+------+
| 2 | Bob  |
```

---

### 🔹 7. **Cross Join**

```python
df1.crossJoin(df2)
```

**Result:**
9 total rows (3 in df1 × 3 in df2), full cartesian product.

---

