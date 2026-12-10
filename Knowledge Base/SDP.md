- [🟡 Open source vs. Databricks ](#open-source-vs-databricks)
- [🟡 Key facts \& gotchas ](#key-facts)
- [🟡 Basics ](#basics)
  - [Streaming table vs. AUTO CDC vs. Materialized view](#st-vs-cdc-vs-mv)
  - [Bronze → silver (SQL \& Python)](#bronze-silver)
  - [Materialized views](#materialized-views)
- [🟡 Advanced ](#advanced)
  - [Streaming joins](#streaming-joins)
  - [AUTO CDC (SCD 1 / SCD 2)](#auto-cdc)
  - [Multi-flow (append flows)](#multi-flow)
- [🟡 Use cases ](#use-cases)
  - [Same order in two files (dedup by key)](#dedup-by-key)
  - [Soft delete in SCD 1](#soft-delete)
- [🟡 MERGE ](#merge)
  - [SCD 1 from changes](#merge-scd1-changes)
  - [SCD 1 from a full snapshot](#merge-scd1-snapshot)
  - [SCD 2 from changes](#merge-scd2-changes)
  - [SCD 2 from a full snapshot](#merge-scd2-snapshot)

<br><br>

# 🟡 Open source vs. Databricks <a id="open-source-vs-databricks"></a><br>

<br>

| Feature | Open source (Apache Spark 4.1+) |
| --- | --- |
| SDP framework (`from pyspark import pipelines as dp`) | 🟢 yes |
| Streaming tables | 🟢 yes |
| Materialized views | 🟢 yes, but always fully recomputed (no Enzyme) |
| Flows (append flow, several flows into one table) | 🟢 yes |
| **Expectations** | 🔶 no, Databricks only |
| AUTO CDC | 🔶 no, Databricks only |
| Auto Loader / `read_files` | 🔶 no, Databricks only |

<br>

**Auto Loader vs. `readStream` (open source)**

| Feature | Auto Loader 🔶 | `readStream` file source 🟢 |
| --- | --- | --- |
| Syntax | `.format("cloudFiles")` + `.option("cloudFiles.format", "csv")` | `.format("csv")` |
| Runs on | Databricks only | any Spark |
| Finding new files | incremental listing or **file notification** mode (cloud events), scales to millions of files | lists the whole directory on every trigger, gets slow with many files |
| Checkpoint | yes (processed files in RocksDB) | yes |
| Schema | inferred and stored in `schemaLocation` | must be given with `.schema(...)` |
| Type inference | `cloudFiles.inferColumnTypes` (default `false` = all `STRING`) | none: **you must provide the schema**, it's required |
| Schema hints | `cloudFiles.schemaHints` | no |
| Schema evolution | `addNewColumns`, `rescue`, `failOnNewColumns`, `none` | no, the schema is fixed |
| Bad values | `_rescued_data` | `_corrupt_record` (only if the column is in the schema) |

<br><br>

# 🟡 Key facts & gotchas <a id="key-facts"></a><br>

<br>

| Topic | Detail |
| --- | --- |
| **Type inference (CSV / JSON)** | `read_files` (SQL) **infers types by default** (`inferColumnTypes = true`). Auto Loader `cloudFiles` (Python) **doesn't** (`cloudFiles.inferColumnTypes = false`), so every column is `STRING`. Fix: `cloudFiles.inferColumnTypes = true`, `cloudFiles.schemaHints`, `.schema(...)`, or cast in silver (common: bronze = raw strings, silver = typed). Parquet / Avro carry their types in the file. |
| **Changing type options on a running stream** | The inferred schema is stored when the stream first runs. Turning on `inferColumnTypes` (or other schema options) later changes nothing until a **full refresh** of the table. |
| **When values go to `_rescued_data`** | Only when a value **can't be read into the column's type** in the stored schema (e.g. `INT` column, value `"abc"`: the column gets `NULL`, `"abc"` goes to `_rescued_data`). A `STRING` column accepts anything, so nothing is rescued. |
| **Expectations and renamed columns** | Expectations are checked on the **result** of the query, so they use the **alias** (`SELECT order_ts AS order_date` → `EXPECT (order_date IS NOT NULL)`), not the original column name. |
| **AUTO CDC: two changes with the same `SEQUENCE BY` value** | No error, but the result is **undefined**: one change wins at random, and after a full refresh it can be the other one. Add a tie-breaker with a struct: `SEQUENCE BY STRUCT(file_modification_time, change_id)` (compared field by field from the left). Prefer `_metadata.file_modification_time` over `current_timestamp()` (that one is the same for the whole batch). |
| **Checkpoints (what a streaming table tracks)** | Each streaming table has its **own checkpoint**. Bronze (Auto Loader) tracks **files by path**: a file already processed is never read again, even if you change its content. Silver (stream from a Delta table) tracks the **versions (commits) of the bronze table** and reads only new ones. |
| **`FAIL UPDATE`: what fails** | Only **that one flow** fails. Independent flows finish normally, downstream tables are **skipped**, the update ends as **Failed**. Bronze has no rules, so the bad row is already in bronze. |
| **`FAIL UPDATE`: what happens to the data** | The failing micro-batch writes **nothing**, also the good rows in it (e.g. two files loaded together = one batch). Micro-batches run **in order**: the ones before are committed, the ones after are never processed. The silver checkpoint doesn't move, so **every rerun reads the same bronze version and fails again**. |
| **`FAIL UPDATE`: how to fix** | Fixing the CSV doesn't help (Auto Loader skips the known path, the bad row is already in bronze). `UPDATE` / `DELETE` in bronze alone doesn't help (silver still reads the old version first, and a non-append commit breaks the stream unless `skipChangeCommits`). Works: fix bronze + **full refresh of silver**, or remove the file + **full refresh of bronze and silver**. In practice: row-level errors → **DROP + quarantine table**; FAIL only as a circuit breaker (bad data is worse than no data). |

<br><br>

# 🟡 Basics <a id="basics"></a><br>

<br>

## Streaming table vs. AUTO CDC vs. Materialized view <a id="st-vs-cdc-vs-mv"></a>

| SDP object | Input (source) | How it refreshes | Typical use |
| --- | --- | --- | --- |
| **Streaming table** | **append-only** (new files, Kafka, append-only Delta) | each row is processed **once**, only new data | bronze ingest, silver cleaning of new records |
| **AUTO CDC**<br>(target is a streaming table) | **change records** (insert / update / delete with an order), e.g. CDC from a DB or CDF | applies the changes: **upsert / delete**, SCD 1 or SCD 2 | silver "current state" of customers, orders, change history |
| **Materialized view** | **anything**, also tables with update / delete / overwrite | the result is always correct. Recomputed (incrementally where possible, otherwise fully). | gold aggregations, joins, BI, or silver on top of a bronze that gets overwritten |

<br>

## Bronze → silver (SQL & Python) <a id="bronze-silver"></a>

🔶 **Databricks-specific** in this form (`read_files`, Auto Loader, expectations) · 🟢 the core SDP framework is also open source in Apache Spark 4.1+

**SQL**

| Command | What it does |
| --- | --- |
| <pre style="white-space:pre"><span style="color:#6A9955">-- BRONZE</span><br><span style="color:#569CD6">CREATE OR REFRESH STREAMING TABLE</span> bronze_events<br><span style="color:#569CD6">AS SELECT</span> &#42;<br><span style="color:#569CD6">FROM STREAM</span> <span style="color:#C586C0">read_files</span>(<br>  <span style="color:#CE9178">'/Volumes/main/bronze/raw/events/'</span>,<br>  format =&gt; <span style="color:#CE9178">'json'</span><br>);<br><br><span style="color:#6A9955">-- SILVER</span><br><span style="color:#569CD6">CREATE OR REFRESH STREAMING TABLE</span> silver_events (<br>  <span style="color:#569CD6">CONSTRAINT</span> valid_id <span style="color:#569CD6">EXPECT</span> (event_id <span style="color:#569CD6">IS NOT NULL</span>) <span style="color:#569CD6">ON VIOLATION DROP ROW</span><br>)<br><span style="color:#569CD6">AS SELECT</span> &#42;<br><span style="color:#569CD6">FROM STREAM</span> bronze_events;</pre> | **SDP in SQL.** You only declare the tables, the pipeline works out the order from the dependencies (silver reads from bronze). `STREAM read_files` is Auto Loader inside. `EXPECT ... ON VIOLATION DROP ROW` drops bad rows (all options: see the table below). Checkpoints and schema location are managed for you. Runs only as a pipeline, not as a notebook cell. |

🔶 Expectations in SQL work in SDP and in Databricks SQL streaming tables / materialized views.

| Format | What happens to a bad row |
| --- | --- |
| `CONSTRAINT name EXPECT (condition)` | **Warn** (default): the row is kept, the violation is only counted in the metrics. |
| `CONSTRAINT name EXPECT (condition) ON VIOLATION DROP ROW` | **Drop**: the row is not written, the count shows in the metrics. |
| `CONSTRAINT name EXPECT (condition) ON VIOLATION FAIL UPDATE` | **Fail**: the whole update stops, nothing is written. |

<br>

**Python**

| Command | What it does |
| --- | --- |
| <pre style="white-space:pre"><span style="color:#569CD6">from</span> pyspark <span style="color:#569CD6">import</span> pipelines <span style="color:#569CD6">as</span> dp<br><br><span style="color:#6A9955"># BRONZE</span><br><span style="color:#C586C0">@dp.table</span>(name=<span style="color:#CE9178">"bronze_events"</span>)<span style="color:#6A9955">   # table name comes from name=..., the function name can be anything</span><br><span style="color:#569CD6">def</span> <span style="color:#C586C0">bronze_events</span>():<br>    <span style="color:#569CD6">return</span> (spark.readStream<br>              .<span style="color:#C586C0">format</span>(<span style="color:#CE9178">"cloudFiles"</span>)<br>              .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"cloudFiles.format"</span>, <span style="color:#CE9178">"json"</span>)<br>              .<span style="color:#C586C0">load</span>(<span style="color:#CE9178">"/Volumes/main/bronze/raw/events/"</span>))<br><br><span style="color:#6A9955"># SILVER</span><br><span style="color:#C586C0">@dp.table</span>(name=<span style="color:#CE9178">"silver_events"</span>)<span style="color:#6A9955">   # table name comes from name=..., the function name can be anything</span><br><span style="color:#C586C0">@dp.expect_or_drop</span>(<span style="color:#CE9178">"valid_id"</span>, <span style="color:#CE9178">"event_id IS NOT NULL"</span>)<br><span style="color:#569CD6">def</span> <span style="color:#C586C0">silver_events</span>():<br>    <span style="color:#569CD6">return</span> spark.readStream.<span style="color:#C586C0">table</span>(<span style="color:#CE9178">"bronze_events"</span>)</pre> | **SDP in Python.** Same as SQL, written with decorators. The function only returns a DataFrame: no `writeStream`, checkpoint or trigger. `@dp.expect_or_drop` is the same as `ON VIOLATION DROP ROW` (all options: see the table below). Older code uses `import dlt` / `@dlt.table`. |

🔶 Expectations in Python work only in SDP.

| Format | What happens to a bad row |
| --- | --- |
| `@dp.expect("valid_type", "event_type IS NOT NULL")` | **Warn**: kept, only counted. |
| `@dp.expect_or_drop("valid_id", "event_id IS NOT NULL")` | **Drop**: not written. |
| `@dp.expect_or_fail("valid_ts", "ts IS NOT NULL")` | **Fail**: the update stops. |
| `@dp.expect_all({"valid_id": "event_id IS NOT NULL", "valid_ts": "ts IS NOT NULL"})` | **Warn**, several rules at once (dict name → condition). |
| `@dp.expect_all_or_drop({"valid_id": "event_id IS NOT NULL", "positive_amount": "amount > 0"})` | **Drop** if any of the rules fails. |
| `@dp.expect_all_or_fail({"valid_id": "event_id IS NOT NULL", "no_rescued_data": "_rescued_data IS NULL"})` | **Fail** if any of the rules fails. |

<br>

## Materialized views <a id="materialized-views"></a>

🟢 materialized views are also part of open-source SDP · 🔶 incremental refresh (Enzyme) is Databricks-specific, on serverless only

| Command | What it does |
| --- | --- |
| <pre style="white-space:pre"><span style="color:#569CD6">CREATE OR REFRESH MATERIALIZED VIEW</span> sdp_pipelines._gold.exclusive_customers_gold<br><span style="color:#569CD6">AS SELECT</span><br>  c.customer_id, c.first_name, c.last_name, c.email, c.city, c.country,<br>  o.lifetime_value<br><span style="color:#569CD6">FROM</span> sdp_pipelines._silver.customers_silver <span style="color:#569CD6">AS</span> c<br><span style="color:#569CD6">INNER JOIN</span> (<br>  <span style="color:#569CD6">SELECT</span> customer_id, <span style="color:#C586C0">SUM</span>(total_amount) <span style="color:#569CD6">AS</span> lifetime_value<br>  <span style="color:#569CD6">FROM</span> sdp_pipelines._silver.orders_silver<br>  <span style="color:#569CD6">GROUP BY</span> customer_id<br>  <span style="color:#569CD6">HAVING</span> <span style="color:#C586C0">SUM</span>(total_amount) &gt; 900<br>) <span style="color:#569CD6">AS</span> o<br>  <span style="color:#569CD6">ON</span> c.customer_id = o.customer_id;</pre> | **SQL.** Same as the Python version: aggregate and filter the orders in a subquery (`HAVING`), then join the customers. `MATERIALIZED VIEW` instead of `STREAMING TABLE`, and the sources are read **without `STREAM`** (batch), so the result is always correct, even if the sources get updates / deletes. |
| <pre style="white-space:pre"><span style="color:#569CD6">from</span> pyspark <span style="color:#569CD6">import</span> pipelines <span style="color:#569CD6">as</span> dp<br><span style="color:#569CD6">from</span> pyspark.sql <span style="color:#569CD6">import</span> functions <span style="color:#569CD6">as</span> F<br><br><span style="color:#C586C0">@dp.materialized_view</span>(name=<span style="color:#CE9178">"sdp_pipelines._gold.exclusive_customers_gold"</span>)<span style="color:#6A9955">   # full name: catalog.schema.table</span><br><span style="color:#569CD6">def</span> <span style="color:#C586C0">exclusive_customers</span>():<br>    orders = (spark.read.<span style="color:#C586C0">table</span>(<span style="color:#CE9178">"sdp_pipelines._silver.orders_silver"</span>)<br>        .<span style="color:#C586C0">groupBy</span>(<span style="color:#CE9178">"customer_id"</span>)<br>        .<span style="color:#C586C0">agg</span>(F.<span style="color:#C586C0">sum</span>(<span style="color:#CE9178">"total_amount"</span>).<span style="color:#C586C0">alias</span>(<span style="color:#CE9178">"lifetime_value"</span>))<br>        .<span style="color:#C586C0">where</span>(F.<span style="color:#C586C0">col</span>(<span style="color:#CE9178">"lifetime_value"</span>) &gt; 900))<span style="color:#6A9955">   # after agg = HAVING</span><br><br>    customers = (spark.read.<span style="color:#C586C0">table</span>(<span style="color:#CE9178">"sdp_pipelines._silver.customers_silver"</span>)<br>        .<span style="color:#C586C0">select</span>(<span style="color:#CE9178">"customer_id"</span>, <span style="color:#CE9178">"first_name"</span>, <span style="color:#CE9178">"last_name"</span>, <span style="color:#CE9178">"email"</span>, <span style="color:#CE9178">"city"</span>, <span style="color:#CE9178">"country"</span>))<br><br>    <span style="color:#569CD6">return</span> customers.<span style="color:#C586C0">join</span>(orders, <span style="color:#569CD6">on</span>=<span style="color:#CE9178">"customer_id"</span>, how=<span style="color:#CE9178">"inner"</span>)</pre> | **Python: aggregation + HAVING + join.** Aggregate and filter the orders first, then join the customers, so the join runs on a small set. `.where()` after `.agg()` works as SQL `HAVING`. `name=` with the full name puts the table in another catalog / schema (a function name can't contain dots). In gold, pick only the columns you need (no technical columns from bronze). |

<br><br>

# 🟡 Advanced <a id="advanced"></a><br>

<br>

## Streaming joins <a id="streaming-joins"></a>

🟢 stream-snapshot and stream-stream joins come from Spark Structured Streaming (open source)

| Type | How | Main catch |
| --- | --- | --- |
| **Stream-snapshot** | `STREAM(orders)` JOIN `customers` (no `STREAM`) → streaming table | Each new row joins with the lookup table **as it is at processing time**. If the lookup changes later, rows already processed are **not updated**. |
| **Materialized view** | both tables without `STREAM` → MV | Result is always correct (recomputed), but more expensive on large data. |
| **Stream-stream** | `STREAM(a)` JOIN `STREAM(b)` → streaming table | Spark keeps rows in **state** until their match arrives. Without a **watermark** and a time condition the state grows forever. |

## AUTO CDC (SCD 1 / SCD 2) <a id="auto-cdc"></a>

🔶 **Databricks-specific**, not in open-source SDP

**Source requirements:** append-only stream (each change = a new row) with a **key**, a **sequence column** (order of changes) and the data columns. An **operation column** is needed only for deletes. The **target must be a streaming table** (not an MV). SCD 1 and SCD 2 have the same syntax, only `SCD TYPE` differs.

**SQL**

<pre style="white-space:pre"><span style="color:#6A9955">-- 1. target table (declaration only)</span><br><span style="color:#569CD6">CREATE</span> <span style="color:#569CD6">OR</span> <span style="color:#569CD6">REFRESH</span> <span style="color:#569CD6">STREAMING</span> <span style="color:#569CD6">TABLE</span> sdp_pipelines._silver.customers_silver_scd_2;<br><br><span style="color:#6A9955">-- 2. AUTO CDC flow into it</span><br><span style="color:#569CD6">CREATE</span> <span style="color:#569CD6">FLOW</span> customers_scd_2<br><span style="color:#569CD6">AS</span> <span style="color:#569CD6">AUTO</span> <span style="color:#569CD6">CDC</span> <span style="color:#569CD6">INTO</span> sdp_pipelines._silver.customers_silver_scd_2<br><span style="color:#569CD6">FROM</span> <span style="color:#569CD6">STREAM</span> sdp_pipelines._silver.customers_silver<br><span style="color:#569CD6">KEYS</span> (customer_id)<br><span style="color:#569CD6">APPLY</span> <span style="color:#569CD6">AS</span> <span style="color:#569CD6">DELETE</span> <span style="color:#569CD6">WHEN</span> operation = <span style="color:#CE9178">'DELETE'</span><br><span style="color:#569CD6">SEQUENCE</span> <span style="color:#569CD6">BY</span> updated_at<br><span style="color:#569CD6">COLUMNS</span> &#42; <span style="color:#569CD6">EXCEPT</span> (_rescued_data, operation)<br><span style="color:#569CD6">STORED</span> <span style="color:#569CD6">AS</span> <span style="color:#569CD6">SCD</span> <span style="color:#569CD6">TYPE</span> 2                    <span style="color:#6A9955">-- or SCD TYPE 1 (default)</span><br><span style="color:#569CD6">TRACK</span> <span style="color:#569CD6">HISTORY</span> <span style="color:#569CD6">ON</span> &#42; <span style="color:#569CD6">EXCEPT</span> (email);      <span style="color:#6A9955">-- SCD 2 only, optional</span></pre>

- **Two steps:** declare the target streaming table, then a flow into it. No `SELECT`.
- **`KEYS (...)`** in parentheses because it can be a list (`KEYS (mandt, vbeln)`). **`SEQUENCE BY`** takes only **one** value, for more columns use `STRUCT(...)`.
- **`APPLY AS DELETE WHEN`** is optional. Without it deletes are never applied (pure upsert).
- **`COLUMNS * EXCEPT (...)`:** columns that don't go into the target (the operation column, technical columns).
- **`STORED AS SCD TYPE 1 | 2`:** default is **1**. Forget it and you get SCD 1.
- **`TRACK HISTORY ON`** ⚠️ **SCD 2 only**, optional. By default a change in **any** column (except keys and sequence) creates a new version. `* EXCEPT (email)`: an email change only overwrites the current version, no new version.
- SCD 2 adds **`__START_AT` / `__END_AT`**. The current version has `__END_AT IS NULL`.
- Strings in single quotes (`'DELETE'`).

**Python**

<pre style="white-space:pre"><span style="color:#569CD6">from</span> pyspark <span style="color:#569CD6">import</span> pipelines <span style="color:#569CD6">as</span> dp<br><span style="color:#569CD6">from</span> pyspark.sql <span style="color:#569CD6">import</span> functions <span style="color:#569CD6">as</span> F<br><br><span style="color:#6A9955"># 1. target table (declaration only), expectations go here</span><br>dp.<span style="color:#C586C0">create_streaming_table</span>(<span style="color:#CE9178">"sdp_pipelines._silver.customers_silver_scd_2"</span>)<br><br><span style="color:#6A9955"># 2. AUTO CDC flow into it</span><br>dp.<span style="color:#C586C0">create_auto_cdc_flow</span>(<br>    target=<span style="color:#CE9178">"sdp_pipelines._silver.customers_silver_scd_2"</span>,<br>    source=<span style="color:#CE9178">"sdp_pipelines._silver.customers_silver"</span>,      <span style="color:#6A9955"># read as a stream</span><br>    keys=[<span style="color:#CE9178">"customer_id"</span>],<br>    sequence_by=F.<span style="color:#C586C0">col</span>(<span style="color:#CE9178">"updated_at"</span>),<br>    apply_as_deletes=F.<span style="color:#C586C0">expr</span>(<span style="color:#CE9178">"operation = 'DELETE'"</span>),<br>    except_column_list=[<span style="color:#CE9178">"_rescued_data"</span>, <span style="color:#CE9178">"operation"</span>],<br>    stored_as_scd_type=2,                                 <span style="color:#6A9955"># or 1 (default)</span><br>    track_history_except_column_list=[<span style="color:#CE9178">"email"</span>],           <span style="color:#6A9955"># SCD 2 only, optional</span><br>)</pre>

- **No function with a decorator:** `create_streaming_table` + `create_auto_cdc_flow`. **Expectations** go into `create_streaming_table` as parameters (`expect_all`, `expect_all_or_drop`, `expect_all_or_fail`).
- **`source`** is a table name, it's read as a stream.
- **`apply_as_deletes`** takes `F.expr("...")` or a column condition `F.col("operation") == "DELETE"`.
- **`stored_as_scd_type`:** default is **1**.
- **`track_history_column_list` / `track_history_except_column_list`** ⚠️ **SCD 2 only**, optional, same as `TRACK HISTORY ON`.
- Older name: `dlt.apply_changes(...)`. From snapshots: `create_auto_cdc_from_snapshot_flow` (Python only).
- Each pipeline file is its own module: **imports in every file**.

<br>

## Multi-flow (append flows) <a id="multi-flow"></a>

🔶 **Databricks-specific** in this form (`read_files`, Auto Loader) · 🟢 append flows are part of open-source SDP

**Idea:** several sources write into **one** streaming table, each through its own **append flow**.

**SQL**

<pre style="white-space:pre"><span style="color:#6A9955">-- 1. target table (declaration only, no query)</span><br><span style="color:#569CD6">CREATE</span> <span style="color:#569CD6">OR</span> <span style="color:#569CD6">REFRESH</span> <span style="color:#569CD6">STREAMING</span> <span style="color:#569CD6">TABLE</span> sdp_pipelines._bronze.orders_all;<br><br><span style="color:#6A9955">-- 2. one append flow per source</span><br><span style="color:#569CD6">CREATE</span> <span style="color:#569CD6">FLOW</span> orders_eshop<br><span style="color:#569CD6">AS</span> <span style="color:#569CD6">INSERT</span> <span style="color:#569CD6">INTO</span> sdp_pipelines._bronze.orders_all <span style="color:#569CD6">BY</span> <span style="color:#569CD6">NAME</span><br><span style="color:#569CD6">SELECT</span> &#42;, <span style="color:#CE9178">'eshop'</span> <span style="color:#569CD6">AS</span> source_system<br><span style="color:#569CD6">FROM</span> <span style="color:#569CD6">STREAM</span> <span style="color:#C586C0">read_files</span>(<span style="color:#CE9178">'/Volumes/sdp_pipelines/_bronze/data_source/eshop/'</span>, format =&gt; <span style="color:#CE9178">'csv'</span>, header =&gt; true);<br><br><span style="color:#569CD6">CREATE</span> <span style="color:#569CD6">FLOW</span> orders_store<br><span style="color:#569CD6">AS</span> <span style="color:#569CD6">INSERT</span> <span style="color:#569CD6">INTO</span> sdp_pipelines._bronze.orders_all <span style="color:#569CD6">BY</span> <span style="color:#569CD6">NAME</span><br><span style="color:#569CD6">SELECT</span> &#42;, <span style="color:#CE9178">'store'</span> <span style="color:#569CD6">AS</span> source_system<br><span style="color:#569CD6">FROM</span> <span style="color:#569CD6">STREAM</span> <span style="color:#C586C0">read_files</span>(<span style="color:#CE9178">'/Volumes/sdp_pipelines/_bronze/data_source/store/'</span>, format =&gt; <span style="color:#CE9178">'csv'</span>, header =&gt; true);<br><br><span style="color:#6A9955">-- 3. one-time backfill of historical data (batch, no STREAM)</span><br><span style="color:#569CD6">CREATE</span> <span style="color:#569CD6">FLOW</span> orders_backfill<br><span style="color:#569CD6">AS</span> <span style="color:#569CD6">INSERT</span> <span style="color:#569CD6">INTO</span> <span style="color:#569CD6">ONCE</span> sdp_pipelines._bronze.orders_all <span style="color:#569CD6">BY</span> <span style="color:#569CD6">NAME</span><br><span style="color:#569CD6">SELECT</span> &#42;, <span style="color:#CE9178">'history'</span> <span style="color:#569CD6">AS</span> source_system<br><span style="color:#569CD6">FROM</span> <span style="color:#C586C0">read_files</span>(<span style="color:#CE9178">'/Volumes/sdp_pipelines/_bronze/data_source/history/'</span>, format =&gt; <span style="color:#CE9178">'csv'</span>, header =&gt; true);</pre>

**Python**

<pre style="white-space:pre"><span style="color:#569CD6">from</span> pyspark <span style="color:#569CD6">import</span> pipelines <span style="color:#569CD6">as</span> dp<br><span style="color:#569CD6">from</span> pyspark.sql <span style="color:#569CD6">import</span> functions <span style="color:#569CD6">as</span> F<br><br><span style="color:#6A9955"># 1. target table (declaration only, no query)</span><br>dp.<span style="color:#C586C0">create_streaming_table</span>(<span style="color:#CE9178">"sdp_pipelines._bronze.orders_all"</span>)<br><br><span style="color:#6A9955"># 2. one append flow per source</span><br><span style="color:#C586C0">@dp.append_flow</span>(target=<span style="color:#CE9178">"sdp_pipelines._bronze.orders_all"</span>, name=<span style="color:#CE9178">"orders_eshop"</span>)<br><span style="color:#569CD6">def</span> <span style="color:#C586C0">orders_eshop</span>():<br>    <span style="color:#569CD6">return</span> (spark.readStream.<span style="color:#C586C0">format</span>(<span style="color:#CE9178">"cloudFiles"</span>)<br>        .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"cloudFiles.format"</span>, <span style="color:#CE9178">"csv"</span>)<br>        .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"header"</span>, <span style="color:#569CD6">True</span>)<br>        .<span style="color:#C586C0">load</span>(<span style="color:#CE9178">"/Volumes/sdp_pipelines/_bronze/data_source/eshop/"</span>)<br>        .<span style="color:#C586C0">withColumn</span>(<span style="color:#CE9178">"source_system"</span>, F.<span style="color:#C586C0">lit</span>(<span style="color:#CE9178">"eshop"</span>)))<br><br><span style="color:#C586C0">@dp.append_flow</span>(target=<span style="color:#CE9178">"sdp_pipelines._bronze.orders_all"</span>, name=<span style="color:#CE9178">"orders_store"</span>)<br><span style="color:#569CD6">def</span> <span style="color:#C586C0">orders_store</span>():<br>    <span style="color:#569CD6">return</span> (spark.readStream.<span style="color:#C586C0">format</span>(<span style="color:#CE9178">"cloudFiles"</span>)<br>        .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"cloudFiles.format"</span>, <span style="color:#CE9178">"csv"</span>)<br>        .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"header"</span>, <span style="color:#569CD6">True</span>)<br>        .<span style="color:#C586C0">load</span>(<span style="color:#CE9178">"/Volumes/sdp_pipelines/_bronze/data_source/store/"</span>)<br>        .<span style="color:#C586C0">withColumn</span>(<span style="color:#CE9178">"source_system"</span>, F.<span style="color:#C586C0">lit</span>(<span style="color:#CE9178">"store"</span>)))<br><br><span style="color:#6A9955"># 3. one-time backfill of historical data (batch read)</span><br><span style="color:#C586C0">@dp.append_flow</span>(target=<span style="color:#CE9178">"sdp_pipelines._bronze.orders_all"</span>, name=<span style="color:#CE9178">"orders_backfill"</span>, once=<span style="color:#569CD6">True</span>)<br><span style="color:#569CD6">def</span> <span style="color:#C586C0">orders_backfill</span>():<br>    <span style="color:#569CD6">return</span> (spark.read.<span style="color:#C586C0">format</span>(<span style="color:#CE9178">"csv"</span>)<br>        .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"header"</span>, <span style="color:#569CD6">True</span>)<br>        .<span style="color:#C586C0">load</span>(<span style="color:#CE9178">"/Volumes/sdp_pipelines/_bronze/data_source/history/"</span>)<br>        .<span style="color:#C586C0">withColumn</span>(<span style="color:#CE9178">"source_system"</span>, F.<span style="color:#C586C0">lit</span>(<span style="color:#CE9178">"history"</span>)))</pre>

- **Why flows and not `UNION`:** a new source = a new flow, **no full refresh**. With `UNION` you change the table's query, so the whole table needs a full refresh.
- **Each flow has its own checkpoint.** The **flow name** is its identity: rename a flow and it counts as new, so it reads everything again (duplicates in an append table).
- **`BY NAME`** matches columns by **name**, not by position (sources can have a different column order). In SDP SQL it's a **required** part of the syntax. In Python, columns are matched by name automatically.
- **`INSERT INTO ONCE` / `once=True`:** the flow runs only **once** (again only on a full refresh). For backfills of historical data. The query can be batch (no `STREAM`).
- **Target:** declared once, without a query. Its schema comes from the flows.
- **`source_system`** column: you can always tell which source a row came from.
- Append flows only **add rows**. For upserts into one table from several sources, use several AUTO CDC flows into the same target.

<br>

<br><br>

# 🟡 Use cases <a id="use-cases"></a><br>

<br>

## Same order in two files (dedup by key) <a id="dedup-by-key"></a>

**Problem:** the same order arrives in `orders_001.csv` and again in `orders_002.csv` (source re-sent the file, overlapping exports, a job re-run). Sometimes identical, sometimes with a changed value. Silver should have **one row per order, the latest version**.

| Command | What it does |
| --- | --- |
| <pre style="white-space:pre"><span style="color:#569CD6">CREATE OR REFRESH STREAMING TABLE</span> orders_silver;<br><br><span style="color:#569CD6">CREATE FLOW</span> orders_dedup <span style="color:#569CD6">AS AUTO CDC INTO</span> orders_silver<br><span style="color:#569CD6">FROM STREAM</span>(orders_bronze)<br><span style="color:#569CD6">KEYS</span> (order_id)<br><span style="color:#569CD6">SEQUENCE BY</span> ingestion_time<br><span style="color:#569CD6">STORED AS SCD TYPE</span> 1;</pre> | **AUTO CDC SCD 1 as dedup**, even though the source is not real CDC. First file → insert. Same `order_id` in a later file → overwrites, still one row. If a value changed, the newer version (by `SEQUENCE BY`) wins. Works even if the duplicate comes a month later: no watermark, the state is the target table itself. Bronze keeps all duplicates (faithful copy of the source). |

| Other option | Why not here |
| --- | --- |
| `dropDuplicatesWithinWatermark(["order_id"])` | Remembers keys only within the watermark. A duplicate file arriving later than that gets through. Also keeps the **first** version, not the latest. |
| `dropDuplicates(["order_id"])` without watermark | Remembers all keys forever, the state grows without limit. Also keeps the first version. |
| MV with `QUALIFY ROW_NUMBER() ... = 1` | Correct, but recomputes on every refresh, more expensive on large data. |

<br>

**Outside SDP:** the same with a classic `MERGE`, see [MERGE](#merge).

## Soft delete in SCD 1 <a id="soft-delete"></a>

**Problem:** SCD 1 with deletes removes the row completely, you can't see that the customer existed or when they were deleted. **Soft delete** = keep the last record and only mark it as deleted.

**AUTO CDC:** leave out `APPLY AS DELETE WHEN` and keep the `operation` column.

<pre style="white-space:pre"><span style="color:#569CD6">CREATE</span> <span style="color:#569CD6">OR</span> <span style="color:#569CD6">REFRESH</span> <span style="color:#569CD6">STREAMING</span> <span style="color:#569CD6">TABLE</span> sdp_pipelines._silver.customers_silver_scd_1;<br><br><span style="color:#569CD6">CREATE</span> <span style="color:#569CD6">FLOW</span> customers_scd_1<br><span style="color:#569CD6">AS</span> <span style="color:#569CD6">AUTO</span> <span style="color:#569CD6">CDC</span> <span style="color:#569CD6">INTO</span> sdp_pipelines._silver.customers_silver_scd_1<br><span style="color:#569CD6">FROM</span> <span style="color:#569CD6">STREAM</span> sdp_pipelines._silver.customers_silver<br><span style="color:#569CD6">KEYS</span> (customer_id)<br><span style="color:#6A9955">-- no APPLY AS DELETE WHEN → a delete is just another upsert</span><br><span style="color:#569CD6">SEQUENCE</span> <span style="color:#569CD6">BY</span> updated_at<br><span style="color:#569CD6">COLUMNS</span> &#42; <span style="color:#569CD6">EXCEPT</span> (_rescued_data)        <span style="color:#6A9955">-- keep the operation column</span><br><span style="color:#569CD6">STORED</span> <span style="color:#569CD6">AS</span> <span style="color:#569CD6">SCD</span> <span style="color:#569CD6">TYPE</span> 1;<br><br><span style="color:#6A9955">-- active customers only</span><br><span style="color:#569CD6">SELECT</span> &#42; <span style="color:#569CD6">FROM</span> sdp_pipelines._silver.customers_silver_scd_1<br><span style="color:#569CD6">WHERE</span> operation != <span style="color:#CE9178">'DELETE'</span>;</pre>

- The delete record overwrites the row like any update, so the last row has `operation = 'DELETE'` and `updated_at` = when it was deleted.
- If the customer comes back (`INSERT` later), the row is simply overwritten again.
- Downstream (gold, BI) must filter `operation != 'DELETE'`, or put a view on top that does it.

**MERGE:** instead of `THEN DELETE`, update a flag (the target needs `is_deleted` / `deleted_at` columns).

<pre style="white-space:pre"><span style="color:#569CD6">WHEN</span> <span style="color:#569CD6">MATCHED</span> <span style="color:#569CD6">AND</span> s.operation = <span style="color:#CE9178">'DELETE'</span> <span style="color:#569CD6">AND</span> s.updated_at &gt; t.updated_at <span style="color:#569CD6">THEN</span><br>  <span style="color:#569CD6">UPDATE</span> <span style="color:#569CD6">SET</span><br>    t.is_deleted = <span style="color:#569CD6">true</span>,<br>    t.deleted_at = s.updated_at</pre>

<br>

<br><br>

# 🟡 MERGE <a id="merge"></a><br>

<br>

🟢 Delta Lake open source · the same pattern in dbt incremental (`unique_key`), Fabric, Snowflake… (the lingua franca of upsert / CDC)

| Version | Source | A delete comes as |
| --- | --- | --- |
| [SCD 1 from changes](#merge-scd1-changes) | change records (CDC feed with an `operation` column) | a record with `operation = 'DELETE'` |
| [SCD 1 from a full snapshot](#merge-scd1-snapshot) | full export of the table every time | the key is missing in the snapshot |
| [SCD 2 from changes](#merge-scd2-changes) | change records | a record with `operation = 'DELETE'` |
| [SCD 2 from a full snapshot](#merge-scd2-snapshot) | full export of the table every time | the key is missing in the snapshot |

<br>

## SCD 1 from changes <a id="merge-scd1-changes"></a>

<pre style="white-space:pre"><span style="color:#569CD6">MERGE</span> <span style="color:#569CD6">INTO</span> silver.orders <span style="color:#569CD6">AS</span> t<br><span style="color:#569CD6">USING</span> (<br>  <span style="color:#6A9955">-- 1. dedup inside the new data: keep only the latest change per key</span><br>  <span style="color:#569CD6">SELECT</span> &#42; <span style="color:#569CD6">FROM</span> bronze.orders_changes<br>  <span style="color:#569CD6">WHERE</span> ingestion_time &gt;=   <span style="color:#6A9955">-- only new data (high-water mark from the target)</span><br>    (<span style="color:#569CD6">SELECT</span> <span style="color:#C586C0">COALESCE</span>(<span style="color:#C586C0">MAX</span>(ingestion_time), <span style="color:#569CD6">TIMESTAMP</span> <span style="color:#CE9178">'1900-01-01'</span>) <span style="color:#569CD6">FROM</span> silver.orders)<br>  <span style="color:#569CD6">QUALIFY</span> <span style="color:#C586C0">ROW_NUMBER</span>() <span style="color:#569CD6">OVER</span> (<span style="color:#569CD6">PARTITION</span> <span style="color:#569CD6">BY</span> order_id <span style="color:#569CD6">ORDER</span> <span style="color:#569CD6">BY</span> ingestion_time <span style="color:#569CD6">DESC</span>) = 1<br>) <span style="color:#569CD6">AS</span> s<br><span style="color:#569CD6">ON</span> t.order_id = s.order_id<br><br><span style="color:#6A9955">-- 2. delete: key exists, change is a delete and is newer</span><br><span style="color:#569CD6">WHEN</span> <span style="color:#569CD6">MATCHED</span> <span style="color:#569CD6">AND</span> s.operation = <span style="color:#CE9178">'DELETE'</span> <span style="color:#569CD6">AND</span> s.ingestion_time &gt; t.ingestion_time <span style="color:#569CD6">THEN</span><br>  <span style="color:#569CD6">DELETE</span><br><br><span style="color:#6A9955">-- 3. update: key exists, change is newer</span><br><span style="color:#569CD6">WHEN</span> <span style="color:#569CD6">MATCHED</span> <span style="color:#569CD6">AND</span> s.ingestion_time &gt; t.ingestion_time <span style="color:#569CD6">THEN</span><br>  <span style="color:#569CD6">UPDATE</span> <span style="color:#569CD6">SET</span><br>    t.status_id      = s.status_id,<br>    t.quantity       = s.quantity,<br>    t.unit_price     = s.unit_price,<br>    t.ingestion_time = s.ingestion_time<br><br><span style="color:#6A9955">-- 4. insert: new key, but not a delete</span><br><span style="color:#569CD6">WHEN</span> <span style="color:#569CD6">NOT</span> <span style="color:#569CD6">MATCHED</span> <span style="color:#569CD6">AND</span> s.operation != <span style="color:#CE9178">'DELETE'</span> <span style="color:#569CD6">THEN</span><br>  <span style="color:#569CD6">INSERT</span> (order_id, customer_id, product_id, status_id, quantity, unit_price, order_ts, ingestion_time)<br>  <span style="color:#569CD6">VALUES</span> (s.order_id, s.customer_id, s.product_id, s.status_id, s.quantity, s.unit_price, s.order_ts, s.ingestion_time);</pre>

- **1. `USING` + `QUALIFY`:** one key can have several changes in one batch. `MERGE` fails if more source rows match one target row, so dedup first. If the key is **not** in the target yet, `MERGE` doesn't fail but **inserts both** rows (silent duplicate).
- **High-water mark with `>=`:** rows with the max time are read again, but the `>` in the `WHEN` conditions makes them a no-op, so rows that share the same time are not lost. `COALESCE`: on an empty target `MAX` is `NULL` and nothing would be read. A row **older** than the max that arrives late is still skipped.
- **2.–4. `WHEN` clauses** are checked **in order**, the first that fits wins. That's why the delete is before the update.
- **`s.ingestion_time > t.ingestion_time`:** an older change that arrives late doesn't overwrite a newer one (what `SEQUENCE BY` does in AUTO CDC).
- **Explicit `INSERT` columns:** the source has an extra `operation` column that the target doesn't have.
- **What it doesn't solve:** a delete that arrives before an older insert → the row comes back (AUTO CDC keeps tombstones for this). In streaming, run it in `foreachBatch` with the batch instead of the `WHERE` filter.

<br>

## SCD 1 from a full snapshot <a id="merge-scd1-snapshot"></a>

<pre style="white-space:pre"><span style="color:#569CD6">MERGE</span> <span style="color:#569CD6">INTO</span> silver.customers <span style="color:#569CD6">AS</span> t<br><span style="color:#569CD6">USING</span> (<br>  <span style="color:#6A9955">-- only the latest full snapshot</span><br>  <span style="color:#569CD6">SELECT</span> &#42; <span style="color:#569CD6">FROM</span> bronze.customers_snapshot<br>  <span style="color:#569CD6">WHERE</span> snapshot_date = (<span style="color:#569CD6">SELECT</span> <span style="color:#C586C0">MAX</span>(snapshot_date) <span style="color:#569CD6">FROM</span> bronze.customers_snapshot)<br>) <span style="color:#569CD6">AS</span> s<br><span style="color:#569CD6">ON</span> t.customer_id = s.customer_id<br><br><span style="color:#6A9955">-- update only if something really changed (&lt;=&gt; = null-safe equal)</span><br><span style="color:#569CD6">WHEN</span> <span style="color:#569CD6">MATCHED</span> <span style="color:#569CD6">AND</span> <span style="color:#569CD6">NOT</span> (<br>      t.first_name &lt;=&gt; s.first_name<br>  <span style="color:#569CD6">AND</span> t.last_name  &lt;=&gt; s.last_name<br>  <span style="color:#569CD6">AND</span> t.email      &lt;=&gt; s.email<br>  <span style="color:#569CD6">AND</span> t.city       &lt;=&gt; s.city<br>  <span style="color:#569CD6">AND</span> t.country    &lt;=&gt; s.country) <span style="color:#569CD6">THEN</span><br>  <span style="color:#569CD6">UPDATE</span> <span style="color:#569CD6">SET</span><br>    t.first_name = s.first_name,<br>    t.last_name  = s.last_name,<br>    t.email      = s.email,<br>    t.city       = s.city,<br>    t.country    = s.country<br><br><span style="color:#6A9955">-- new key in the snapshot</span><br><span style="color:#569CD6">WHEN</span> <span style="color:#569CD6">NOT</span> <span style="color:#569CD6">MATCHED</span> <span style="color:#569CD6">THEN</span><br>  <span style="color:#569CD6">INSERT</span> (customer_id, first_name, last_name, email, city, country)<br>  <span style="color:#569CD6">VALUES</span> (s.customer_id, s.first_name, s.last_name, s.email, s.city, s.country)<br><br><span style="color:#6A9955">-- key missing in the snapshot = deleted in the source</span><br><span style="color:#569CD6">WHEN</span> <span style="color:#569CD6">NOT</span> <span style="color:#569CD6">MATCHED</span> <span style="color:#569CD6">BY</span> <span style="color:#569CD6">SOURCE</span> <span style="color:#569CD6">THEN</span><br>  <span style="color:#569CD6">DELETE</span>;</pre>

- **Source = the whole table every time**, one row per key. No `operation` column, no sequence: the latest snapshot is the truth.
- **`<=>` (null-safe equal):** `NULL = NULL` is `NULL`, not `true`. With `=` a row with a `NULL` value would look "changed" on every run. Updating only real changes = fewer rewritten files and a clean change history.
- **`WHEN NOT MATCHED BY SOURCE THEN DELETE`:** target rows whose key is not in the snapshot. Only correct with a **full** snapshot: a partial or broken export would delete good rows, so check the row count before the `MERGE`.

<br>

## SCD 2 from changes <a id="merge-scd2-changes"></a>

<pre style="white-space:pre"><span style="color:#6A9955">-- new changes, only the latest per customer</span><br><span style="color:#569CD6">CREATE</span> <span style="color:#569CD6">OR</span> <span style="color:#569CD6">REPLACE</span> <span style="color:#569CD6">TEMP</span> <span style="color:#569CD6">VIEW</span> new_changes <span style="color:#569CD6">AS</span><br><span style="color:#569CD6">SELECT</span> &#42; <span style="color:#569CD6">FROM</span> bronze.customers_changes<br><span style="color:#569CD6">WHERE</span> change_ts &gt;= (<span style="color:#569CD6">SELECT</span> <span style="color:#C586C0">COALESCE</span>(<span style="color:#C586C0">MAX</span>(valid_from), <span style="color:#569CD6">TIMESTAMP</span> <span style="color:#CE9178">'1900-01-01'</span>) <span style="color:#569CD6">FROM</span> silver.customers_history)<br><span style="color:#569CD6">QUALIFY</span> <span style="color:#C586C0">ROW_NUMBER</span>() <span style="color:#569CD6">OVER</span> (<span style="color:#569CD6">PARTITION</span> <span style="color:#569CD6">BY</span> customer_id <span style="color:#569CD6">ORDER</span> <span style="color:#569CD6">BY</span> change_ts <span style="color:#569CD6">DESC</span>) = 1;<br><br><span style="color:#569CD6">MERGE</span> <span style="color:#569CD6">INTO</span> silver.customers_history <span style="color:#569CD6">AS</span> t<br><span style="color:#569CD6">USING</span> (<br>  <span style="color:#6A9955">-- copy A: merge_key = customer_id → matches the current version (closes it)</span><br>  <span style="color:#569CD6">SELECT</span> c.customer_id <span style="color:#569CD6">AS</span> merge_key, c.&#42;<br>  <span style="color:#569CD6">FROM</span> new_changes c<br><br>  <span style="color:#569CD6">UNION</span> <span style="color:#569CD6">ALL</span><br><br>  <span style="color:#6A9955">-- copy B: merge_key = NULL → never matches → inserted as the new version</span><br>  <span style="color:#6A9955">--         only existing customers with a newer change that is not a delete</span><br>  <span style="color:#569CD6">SELECT</span> <span style="color:#569CD6">NULL</span> <span style="color:#569CD6">AS</span> merge_key, c.&#42;<br>  <span style="color:#569CD6">FROM</span> new_changes c<br>  <span style="color:#569CD6">JOIN</span> silver.customers_history h<br>    <span style="color:#569CD6">ON</span> h.customer_id = c.customer_id <span style="color:#569CD6">AND</span> h.is_current <span style="color:#569CD6">AND</span> c.change_ts &gt; h.valid_from<br>  <span style="color:#569CD6">WHERE</span> c.operation != <span style="color:#CE9178">'DELETE'</span><br>) <span style="color:#569CD6">AS</span> s<br><span style="color:#569CD6">ON</span> t.customer_id = s.merge_key <span style="color:#569CD6">AND</span> t.is_current   <span style="color:#6A9955">-- only the current version can match</span><br><br><span style="color:#6A9955">-- update or delete of an existing customer → close the current version</span><br><span style="color:#569CD6">WHEN</span> <span style="color:#569CD6">MATCHED</span> <span style="color:#569CD6">AND</span> s.change_ts &gt; t.valid_from <span style="color:#569CD6">THEN</span><br>  <span style="color:#569CD6">UPDATE</span> <span style="color:#569CD6">SET</span><br>    t.is_current = <span style="color:#569CD6">false</span>,<br>    t.valid_to   = s.change_ts<br><br><span style="color:#6A9955">-- new customer (copy A) or the new version (copy B)</span><br><span style="color:#569CD6">WHEN</span> <span style="color:#569CD6">NOT</span> <span style="color:#569CD6">MATCHED</span> <span style="color:#569CD6">AND</span> s.operation != <span style="color:#CE9178">'DELETE'</span> <span style="color:#569CD6">THEN</span><br>  <span style="color:#569CD6">INSERT</span> (customer_id, first_name, last_name, email, city, country, valid_from, valid_to, is_current)<br>  <span style="color:#569CD6">VALUES</span> (s.customer_id, s.first_name, s.last_name, s.email, s.city, s.country, s.change_ts, <span style="color:#569CD6">NULL</span>, <span style="color:#569CD6">true</span>);</pre>

- **The trick:** one change has to do **two** things (close the old version + insert the new one), but one source row can do only one action. So changed rows go into `USING` **twice**:
  - **copy A** (`merge_key` = `customer_id`): matches the current version → closes it. For a brand new customer there is nothing to match → inserted.
  - **copy B** (`merge_key` = `NULL`): never matches → inserted as the new version. Only for existing customers with a newer change that is not a delete.
- **`ON ... AND t.is_current`:** only the current version can be matched, history rows are never touched.
- **Delete:** closes the current version, no new one is inserted. The history stays.
- **`change_ts > valid_from`** (in copy B and in `WHEN MATCHED`): reading the same change again, or an older change arriving late, does nothing.
- **Dedup = only the latest change per key in one batch:** intermediate changes inside one batch don't make it into the history. AUTO CDC SCD 2 keeps them all.
- `valid_to = NULL` means current (some teams use `'9999-12-31'` instead).

<br>

## SCD 2 from a full snapshot <a id="merge-scd2-snapshot"></a>

<pre style="white-space:pre"><span style="color:#6A9955">-- only the latest full snapshot</span><br><span style="color:#569CD6">CREATE</span> <span style="color:#569CD6">OR</span> <span style="color:#569CD6">REPLACE</span> <span style="color:#569CD6">TEMP</span> <span style="color:#569CD6">VIEW</span> snap <span style="color:#569CD6">AS</span><br><span style="color:#569CD6">SELECT</span> &#42; <span style="color:#569CD6">FROM</span> bronze.customers_snapshot<br><span style="color:#569CD6">WHERE</span> snapshot_date = (<span style="color:#569CD6">SELECT</span> <span style="color:#C586C0">MAX</span>(snapshot_date) <span style="color:#569CD6">FROM</span> bronze.customers_snapshot);<br><br><span style="color:#569CD6">MERGE</span> <span style="color:#569CD6">INTO</span> silver.customers_history <span style="color:#569CD6">AS</span> t<br><span style="color:#569CD6">USING</span> (<br>  <span style="color:#6A9955">-- copy A: every snapshot row, matches the current version</span><br>  <span style="color:#569CD6">SELECT</span> s.customer_id <span style="color:#569CD6">AS</span> merge_key, s.&#42;<br>  <span style="color:#569CD6">FROM</span> snap s<br><br>  <span style="color:#569CD6">UNION</span> <span style="color:#569CD6">ALL</span><br><br>  <span style="color:#6A9955">-- copy B: only CHANGED customers once more, NULL key → inserted as the new version</span><br>  <span style="color:#569CD6">SELECT</span> <span style="color:#569CD6">NULL</span> <span style="color:#569CD6">AS</span> merge_key, s.&#42;<br>  <span style="color:#569CD6">FROM</span> snap s<br>  <span style="color:#569CD6">JOIN</span> silver.customers_history h<br>    <span style="color:#569CD6">ON</span> h.customer_id = s.customer_id <span style="color:#569CD6">AND</span> h.is_current<br>  <span style="color:#569CD6">WHERE</span> <span style="color:#569CD6">NOT</span> (h.first_name &lt;=&gt; s.first_name <span style="color:#569CD6">AND</span> h.last_name &lt;=&gt; s.last_name<br>         <span style="color:#569CD6">AND</span> h.email &lt;=&gt; s.email <span style="color:#569CD6">AND</span> h.city &lt;=&gt; s.city <span style="color:#569CD6">AND</span> h.country &lt;=&gt; s.country)<br>) <span style="color:#569CD6">AS</span> s<br><span style="color:#569CD6">ON</span> t.customer_id = s.merge_key <span style="color:#569CD6">AND</span> t.is_current<br><br><span style="color:#6A9955">-- changed → close the current version</span><br><span style="color:#569CD6">WHEN</span> <span style="color:#569CD6">MATCHED</span> <span style="color:#569CD6">AND</span> <span style="color:#569CD6">NOT</span> (t.first_name &lt;=&gt; s.first_name <span style="color:#569CD6">AND</span> t.last_name &lt;=&gt; s.last_name<br>                  <span style="color:#569CD6">AND</span> t.email &lt;=&gt; s.email <span style="color:#569CD6">AND</span> t.city &lt;=&gt; s.city <span style="color:#569CD6">AND</span> t.country &lt;=&gt; s.country) <span style="color:#569CD6">THEN</span><br>  <span style="color:#569CD6">UPDATE</span> <span style="color:#569CD6">SET</span><br>    t.is_current = <span style="color:#569CD6">false</span>,<br>    t.valid_to   = s.snapshot_date<br><br><span style="color:#6A9955">-- new customer (copy A) or the new version of a changed one (copy B)</span><br><span style="color:#569CD6">WHEN</span> <span style="color:#569CD6">NOT</span> <span style="color:#569CD6">MATCHED</span> <span style="color:#569CD6">THEN</span><br>  <span style="color:#569CD6">INSERT</span> (customer_id, first_name, last_name, email, city, country, valid_from, valid_to, is_current)<br>  <span style="color:#569CD6">VALUES</span> (s.customer_id, s.first_name, s.last_name, s.email, s.city, s.country, s.snapshot_date, <span style="color:#569CD6">NULL</span>, <span style="color:#569CD6">true</span>)<br><br><span style="color:#6A9955">-- current customer missing in the snapshot → deleted in the source → close it</span><br><span style="color:#569CD6">WHEN</span> <span style="color:#569CD6">NOT</span> <span style="color:#569CD6">MATCHED</span> <span style="color:#569CD6">BY</span> <span style="color:#569CD6">SOURCE</span> <span style="color:#569CD6">AND</span> t.is_current <span style="color:#569CD6">THEN</span><br>  <span style="color:#569CD6">UPDATE</span> <span style="color:#569CD6">SET</span><br>    t.is_current = <span style="color:#569CD6">false</span>,<br>    t.valid_to   = <span style="color:#C586C0">current_date</span>();</pre>

- **Same trick as SCD 2 from changes**, but "changed" means the values differ (`<=>`), so copy B contains only the changed customers.
- **`WHEN NOT MATCHED BY SOURCE AND t.is_current`:** a current customer missing in the snapshot was deleted → close the version. `AND t.is_current` is needed because history rows never match, so they are always "not matched by source".
- **`current_date()` in the last clause:** in `NOT MATCHED BY SOURCE` there is no source row, so `s.snapshot_date` can't be used.
- A customer that reappears after a delete gets a new version (copy A finds no current version → insert).
- With many columns, compare a hash of them (e.g. `md5(...)` stored as `row_hash`) instead of a long `<=>` list.

<br>
