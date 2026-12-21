- [🟡 Spark SQL \& PySpark ](#-spark-sql--pyspark-)
  - [Catalog \& schema context](#catalog--schema-context)
  - [Exploring objects](#exploring-objects)
  - [Struct: many columns in one](#struct)
  - [Joins: USING, semi, anti](#joins-semi-anti)
  - [Pattern: snapshot diff](#snapshot-diff)
- [🟡 Functions ](#functions)

<br><br>

# 🟡 Spark SQL & PySpark <br>

<br>

## Catalog & schema context

| Task | Spark SQL | PySpark | What it does |
| --- | --- | --- | --- |
| **Set the default catalog** | `USE CATALOG my_catalog;` | `spark.catalog.setCurrentCatalog("my_catalog")` | Sets the catalog that is used when a name has no catalog in it. |
| **Set the default schema** | `USE SCHEMA data_ingestion;` | `spark.catalog.setCurrentDatabase("data_ingestion")` | Sets the schema inside the current catalog. Together with `USE CATALOG`, you can then write short table names: `orders` means `my_catalog.data_ingestion.orders`. Both settings last for the current Spark session (e.g. the notebook). PySpark still uses the old name **database** for a schema. Same thing, different word. |
| **Show the current catalog & schema** | `SELECT`<br>`  current_catalog(),`<br>`  current_schema();` | `spark.catalog.currentCatalog()`<br>`spark.catalog.currentDatabase()` | Shows which catalog and schema are set right now. Run it after `USE ...` to check, or when you're not sure where an unqualified table name points to. The SQL version returns a one-row table, the PySpark version returns plain strings. |

<br>

## Exploring objects

| Task | Spark SQL | PySpark | What it does |
| --- | --- | --- | --- |
| **List schemas** | `SHOW SCHEMAS;` | `spark.catalog.listDatabases()` | Lists all schemas in the current catalog. Handy for a quick look at what's in the catalog before `USE SCHEMA`. |
| **Describe a schema** | `DESCRIBE SCHEMA EXTENDED data_ingestion;` | `spark.catalog.getDatabase("data_ingestion")` | Shows details about a schema: catalog, name, comment, storage location and owner. `EXTENDED` adds the schema properties too. The PySpark version returns fewer details (name, catalog, description, location). |
| **Describe a table** | `DESCRIBE TABLE EXTENDED orders;` | `spark.catalog.getTable("orders")`<br>`spark.catalog.listColumns("orders")` | First lists the columns with their data types and comments. `EXTENDED` adds a **Detailed Table Information** part below: catalog, schema, owner, created time, type (`MANAGED` / `EXTERNAL`), storage location, format (e.g. `delta`) and table properties. In PySpark, `getTable()` returns the table info and `listColumns()` the columns. |
| **Describe a volume** | `DESCRIBE VOLUME my_volume;` | – | Shows details about a Unity Catalog volume: catalog, schema, name, owner, type (`MANAGED` / `EXTERNAL`), storage location and comment. There's no `EXTENDED` here and no PySpark API for it. In Python, use `spark.sql("DESCRIBE VOLUME my_volume")`. |

<br>

## Struct: many columns in one <a id="struct"></a>

| Task | Spark SQL | PySpark | What it does |
| --- | --- | --- | --- |
| **Build a struct** | `struct(first_name, last_name, email) AS person` | `F.struct("first_name", "last_name", "email")`<br>`F.struct(*cols)` | Packs several columns into **one column** of type `STRUCT` (a small row inside a column). `*cols` is Python unpacking: the list goes in as separate arguments, in **one** call (a `for` loop would call the function once per column instead). `F.struct(cols)` with a plain list works too, PySpark unpacks it itself. `*` is the habit that works for any function. |
| **Read a field / expand it back** | `person.email`<br>`person.*` | `F.col("person.email")`<br>`df.select("person.*")` | Dot for one field, `.*` turns the struct back into separate columns. |
| **Compare whole rows (null-safe)** | `struct(c.a, c.b) <=> struct(p.a, p.b)` | `current_row.eqNullSafe(previous_row)` | Compares all fields at once, `NULL` equals `NULL`. One condition instead of `a <=> a2 AND b <=> b2 AND ...`, and with a list comprehension it works for any number of columns. Not equal = something changed. Cheaper than a hash and no collisions. Used in the [snapshot diff](#snapshot-diff). |
| **All rows of a group in one column** | `SELECT order_id,`<br>`  collect_list(struct(product_id, quantity)) AS items`<br>`FROM order_lines GROUP BY order_id` | `.groupBy("order_id")`<br>`.agg(F.collect_list(F.struct("product_id", "quantity")).alias("items"))` | One row per order, all its lines as an **array of structs**. |
| **Row as JSON** | `to_json(struct(*))` | `F.to_json(F.struct("*"))` | The whole row as one JSON string: for logs, an API, Kafka. |
| **Latest row without a window** | `max(struct(order_ts, status)).status` | `F.max(F.struct("order_ts", "status"))["status"]` | Structs compare **field by field from the left**, so `max` picks the one with the latest `order_ts` and you get its other fields too. For one column, shorter: `max_by(status, order_ts)`. |
| **Several columns where only one is accepted** | `SEQUENCE BY STRUCT(file_modification_time, change_id)` | `sequence_by=F.struct("file_modification_time", "change_id")` | The universal trick: a struct turns several columns into **one comparable value** (field by field from the left: if the first is equal, the second decides). Works wherever a function takes only one value: AUTO CDC `SEQUENCE BY` (tie-breaker for changes with the same time), `max` / `min`, comparing rows. |
| **Row hash** | `sha2(to_json(struct(*)), 256)` | `F.sha2(F.to_json(F.struct("*")), 256)` | One value for the whole row, stored as `row_hash` to detect changes quickly. |

<br>

## Joins: USING, semi, anti <a id="joins-semi-anti"></a>

| Task | Spark SQL | PySpark | What it does |
| --- | --- | --- | --- |
| **Join on same-named columns** | `a JOIN b USING (customer_id, order_id)` | `a.join(b, on=["customer_id", "order_id"])` | A **list of column names**, the join is equality on all of them. They must have the **same name** in both tables. The key columns appear only **once** in the result. Different names: use a condition `a.join(b, a.customer_id == b.cust_id)` or `withColumnRenamed` first. |
| **Left anti** | `a LEFT ANTI JOIN b ON ...` | `a.join(b, on=keys, how="left_anti")` | Rows from `a` that have **no match** in `b`. Only the columns of `a`. Same as `WHERE NOT EXISTS (...)`. |
| **Left semi** | `a LEFT SEMI JOIN b ON ...` | `a.join(b, on=keys, how="left_semi")` | Rows from `a` that **have a match** in `b`. Only the columns of `a`. Unlike `inner`, a row comes back **once** even if `b` has several matches: it doesn't create duplicates (but doesn't remove existing ones either). Same as `WHERE EXISTS (...)`. |

<br>

## Pattern: snapshot diff <a id="snapshot-diff"></a>

Two full snapshots of a table (previous and current) → change records Insert / Delete / Update. This is what **AUTO CDC FROM SNAPSHOT** does under the hood. The result can go into a `MERGE` or AUTO CDC as normal change records.

<pre style="white-space:pre"><span style="color:#569CD6">from</span> pyspark.sql <span style="color:#569CD6">import</span> functions <span style="color:#569CD6">as</span> F<br><br>key_columns     = [<span style="color:#CE9178">"customer_id"</span>]<br>non_key_columns = [c <span style="color:#569CD6">for</span> c <span style="color:#569CD6">in</span> df_current.columns <span style="color:#569CD6">if</span> c <span style="color:#569CD6">not</span> <span style="color:#569CD6">in</span> key_columns]<br><br><span style="color:#6A9955"># INSERTS: key only in the current snapshot</span><br>df_inserts = (df_current<br>    .<span style="color:#C586C0">join</span>(df_previous, on=key_columns, how=<span style="color:#CE9178">"left_anti"</span>)<br>    .<span style="color:#C586C0">withColumn</span>(<span style="color:#CE9178">"operation"</span>, F.<span style="color:#C586C0">lit</span>(<span style="color:#CE9178">"Insert"</span>)))<br><br><span style="color:#6A9955"># DELETES: key only in the previous snapshot</span><br>df_deletes = (df_previous<br>    .<span style="color:#C586C0">join</span>(df_current, on=key_columns, how=<span style="color:#CE9178">"left_anti"</span>)<br>    .<span style="color:#C586C0">withColumn</span>(<span style="color:#CE9178">"operation"</span>, F.<span style="color:#C586C0">lit</span>(<span style="color:#CE9178">"Delete"</span>)))<br><br><span style="color:#6A9955"># UPDATES: key in both, at least one non-key value differs</span><br>current_row  = F.<span style="color:#C586C0">struct</span>(&#42;[F.<span style="color:#C586C0">col</span>(<span style="color:#CE9178">f"current.{c}"</span>)  <span style="color:#569CD6">for</span> c <span style="color:#569CD6">in</span> non_key_columns])<br>previous_row = F.<span style="color:#C586C0">struct</span>(&#42;[F.<span style="color:#C586C0">col</span>(<span style="color:#CE9178">f"previous.{c}"</span>) <span style="color:#569CD6">for</span> c <span style="color:#569CD6">in</span> non_key_columns])<br><br>df_updates = (df_current.<span style="color:#C586C0">alias</span>(<span style="color:#CE9178">"current"</span>)<br>    .<span style="color:#C586C0">join</span>(df_previous.<span style="color:#C586C0">alias</span>(<span style="color:#CE9178">"previous"</span>), on=key_columns, how=<span style="color:#CE9178">"inner"</span>)<br>    .<span style="color:#C586C0">filter</span>(~current_row.<span style="color:#C586C0">eqNullSafe</span>(previous_row))<br>    .<span style="color:#C586C0">select</span>(<span style="color:#CE9178">"current.&#42;"</span>)<br>    .<span style="color:#C586C0">withColumn</span>(<span style="color:#CE9178">"operation"</span>, F.<span style="color:#C586C0">lit</span>(<span style="color:#CE9178">"Update"</span>)))<br><br>df_changes = df_inserts.<span style="color:#C586C0">unionByName</span>(df_deletes).<span style="color:#C586C0">unionByName</span>(df_updates)</pre>

- **Inserts / deletes:** `left_anti` in both directions: keys only in the current snapshot = new, keys only in the previous one = deleted.
- **Updates:** `inner` join on the keys = rows in both snapshots. Each side packs its non-key columns into a `struct`, and `eqNullSafe` compares the two "rows" at once. `~` = not equal = something changed. `select("current.*")` keeps the new version.
- **`non_key_columns`** comes from `key_columns`, so a column can't end up in neither list. With metadata (e.g. a `"key"` flag), use `not c.get("key")`, not `== None` (`"key": False` would fall out of both lists).
- **`unionByName`** joins the three by column names, not by position.

<br>

<br>

# 🟡 Functions <a id="functions"></a><br>

Functions we used in real code, one after another.

| Function | Spark SQL | PySpark | What it does |
| --- | --- | --- | --- |
| **`array`** | `array(a, b, c)` | `sf.array(a, b, c)`<br>`sf.array(*list_of_columns)` | Builds **one array column** from several columns / expressions (per row). From a Python list of columns use `*` to unpack it into separate arguments. `NULL` values stay in the array. |
| **`array_compact`** | `array_compact(arr)` | `sf.array_compact(arr)` | Takes **one array** and returns it **without `NULL`s**: `[NULL, "valid_email", NULL]` → `["valid_email"]`. Spark 3.4+. Without it, `size()` also counts the `NULL`s. |

**Example: list of failed rules per row (quarantine)**

```python
sf.array_compact(
    sf.array(*[sf.when(~sf.expr(rule), sf.lit(name))     # failed → rule name, passed → NULL
               for name, rule in drop_rules.items()])
)
# row without email → ["valid_email"]; filter: .where(sf.size("failed_rules") > 0)
```
