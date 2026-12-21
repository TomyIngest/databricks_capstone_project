- [🟡 Open source vs. Databricks ](#open-source-vs-databricks)
- [🟡 Key facts \& gotchas ](#key-facts)
- [🟡 Hints from runs ](#hints-from-runs)
- [🟡 Basics ](#basics)
  - [Table definition: what you can set](#table-options)
  - [Streaming table vs. AUTO CDC vs. Materialized view](#st-vs-cdc-vs-mv)
  - [Bronze ingestion: schema setup](#bronze-schema)
  - [Bronze → silver (SQL \& Python)](#bronze-silver)
  - [Materialized views](#materialized-views)
  - [Streaming joins](#streaming-joins)
  - [AUTO CDC (SCD 1 / SCD 2)](#auto-cdc)
- [🟡 Advanced ](#advanced)
  - [Multi-flow (append flows)](#multi-flow)
  - [Delta vs. Iceberg \& UniForm](#uniform)
  - [Sinks](#sinks)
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
| **When values go to `_rescued_data`** | When a value **can't be read into the column's type** in the stored schema (e.g. `INT` column, value `"abc"`: the column gets `NULL`, `"abc"` goes to `_rescued_data`). A `STRING` column accepts anything, so nothing is rescued. Also when a **column name differs only in case** (`Name` vs `name`, see the case sensitivity row). |
| **Expectations and renamed columns** | Expectations are checked on the **result** of the query, so they use the **alias** (`SELECT order_ts AS order_date` → `EXPECT (order_date IS NOT NULL)`), not the original column name. |
| **AUTO CDC: two changes with the same `SEQUENCE BY` value** | No error, but the result is **undefined**: one change wins at random, and after a full refresh it can be the other one. Add a tie-breaker with a struct: `SEQUENCE BY STRUCT(file_modification_time, change_id)` (compared field by field from the left). Prefer `_metadata.file_modification_time` over `current_timestamp()` (that one is the same for the whole batch). |
| **Case sensitivity of column names (3 layers)** | **Spark SQL:** case-insensitive (`SELECT NAME` finds `name`). **Delta table:** keeps the case you wrote, but `name` and `Name` can't both exist (case-insensitive names). **Auto Loader:** `readerCaseSensitive = true` (default) → a file column `Name` does **not** match schema column `name`: not a new column, not matched, the value goes to `_rescued_data`. `false` → matched into `name`. |
| **Checkpoints (what a streaming table tracks)** | Each streaming table has its **own checkpoint**. Bronze (Auto Loader) tracks **files by path**: a file already processed is never read again, even if you change its content. Silver (stream from a Delta table) tracks the **versions (commits) of the bronze table** and reads only new ones. |
| **`FAIL UPDATE`: what fails** | Only **that one flow** fails. Independent flows finish normally, downstream tables are **skipped**, the update ends as **Failed**. Bronze has no rules, so the bad row is already in bronze. |
| **`FAIL UPDATE`: what happens to the data** | The failing micro-batch writes **nothing**, also the good rows in it (e.g. two files loaded together = one batch). Micro-batches run **in order**: the ones before are committed, the ones after are never processed. The silver checkpoint doesn't move, so **every rerun reads the same bronze version and fails again**. |
| **`FAIL UPDATE`: how to fix** | Fixing the CSV doesn't help (Auto Loader skips the known path, the bad row is already in bronze). `UPDATE` / `DELETE` in bronze alone doesn't help (silver still reads the old version first, and a non-append commit breaks the stream unless `skipChangeCommits`). Works: fix bronze + **full refresh of silver**, or remove the file + **full refresh of bronze and silver**. In practice: row-level errors → **DROP + quarantine table**; FAIL only as a circuit breaker (bad data is worse than no data). |
| **Two ways to create a streaming table** | **With a query** (the table fills itself): Python `@dp.table` + a function returning `readStream` (returning batch `read` → materialized view instead); SQL `CREATE OR REFRESH STREAMING TABLE t AS SELECT ... FROM STREAM ...`. **Empty, without a query** (only a target, filled by a flow: AUTO CDC or append flow): Python `dp.create_streaming_table("t")`; SQL `CREATE OR REFRESH STREAMING TABLE t;` (no `AS`). In SQL the only difference is the missing `AS SELECT`, in Python they are two different functions. `dlt` = the old module name (Delta Live Tables), same functions. |
| **Streaming table vs. `writeStream.toTable()`** | A **streaming table** exists only in SDP (pipeline or `CREATE STREAMING TABLE` in Databricks SQL, also SDP under the hood): SDP manages the checkpoint, full refresh, expectations. `spark.readStream ... .writeStream.toTable(...)` in a notebook = plain Spark, creates an **ordinary Delta table**: you manage the checkpoint (`checkpointLocation`), triggering and refresh yourself. Same streaming mechanism, different owner. |

<br><br>

# 🟡 Hints from runs <a id="hints-from-runs"></a><br>

Findings from my own hands-on runs (customers CSV pipeline).

| Scenario | What happened / lesson |
| --- | --- |
| **CSV without `header` option** | **Inference / schema hints:** worked fine without `header`, Auto Loader detected the header row itself. **Explicit schema (`.schema(...)`):** `header` must be set (`.option("header", "true")`), otherwise the header row is read as data. Safest: always set it (plain Spark CSV defaults to `header = false`). |
| **`.schema(...)` on a table** (`spark.readStream.table("bronze").schema(...)`) | Fails: after `.table()` you have a DataFrame, `df.schema` is only a property → `'StructType' object is not callable`. Before `.table()` it doesn't work either: a Delta table has its schema in the log, no schema at read time. `.schema(...)` / schema hints exist **only when reading files**. From a table you type with a **cast**: `sf.expr("try_cast(number_of_kids AS INT)")`. Use `try_cast`, not `cast`: serverless runs in ANSI mode, so `cast("two" AS INT)` **fails the whole stream**, `try_cast` returns `NULL` (catch it with an expectation / quarantine). |
| **`_rescued_data` appeared by itself** (no schema set **and** with schema hints) | With schema **inference**, also with **schema hints** (hints = inference + a few fixed types), Auto Loader adds `_rescued_data` **automatically**. With an **explicit schema** it doesn't: add `.option("rescuedDataColumn", "_rescued_data")`. In an all-`STRING` bronze it is mostly empty (any value fits a string). It fills only for data that doesn't match the stored schema: a column name with different case, extra values in a row, or a new column when `schemaEvolutionMode = rescue`. |
| **Wrong type in a typed column** (`customers_002.csv`: `"two"`, `"none"`, `"3 kids"` in `number_of_kids INT` via schema hints) | Stream did **not** fail, all rows were written. The typed column got `NULL`, the original value went to `_rescued_data` as JSON (e.g. `{"number_of_kids":"two","_file_path":"..."}`). Catch it in silver: `_rescued_data IS NULL` expectation → quarantine. |
| **Missing column** (`customers_003.csv` without `email`) | Expected a failure, but the stream did **not** fail: `email` = `NULL` for all rows of that file. A missing column is not a schema change (the stored schema still has it), only new columns stop the stream. Danger: it fails **silently**. Catch it in silver: `email IS NOT NULL` expectation. |
| **Different case in a column name** (`customers_004.csv`: `Name` instead of `name`) | Stream did **not** fail. ⚠️ `Name` is **NOT a new column**: the schema stays the same, nothing is added (Delta column names are case-insensitive, `name` and `Name` can't both exist). A new column would stop the stream (`UnknownFieldException`) and appear after a restart, that did not happen. `name` = `NULL`, the value went to `_rescued_data` (e.g. `{"Name":"Julia",...}`). Reason: Auto Loader option `readerCaseSensitive` (default `true`) = a case mismatch is rescued, not matched. Set it to `false` to match columns case-insensitively. |
| **New column** (`customers_005.csv` with `address`) | The flow **failed** (`UnknownFieldException`, mode `addNewColumns`), but SDP **restarted it right away by itself** within the same update, and the restart **added `address`** to the table. No manual action needed. Old rows have `address` = `NULL`. Outside SDP (plain stream in a job) you need the restart yourself: job retry. |
| **Quarantine with rules in a dict** (files 001–005) | `drop_rules` dict used **once**: silver `@dp.expect_all_or_drop(drop_rules)` + `.where("_rescued_data IS NULL")`, quarantine `.where(f"NOT ({' AND '.join(['_rescued_data IS NULL', *drop_rules.values()])})")`. Result: **45 rows** in quarantine (5 bad kids + 20 without email + 20 with `Name`), as expected. Inside `NOT ( ... )` always the conditions of a **good** row (De Morgan: `NOT (a AND b)` = `NOT a OR NOT b`). `*` unpacks the dict values into the list, without it `join` fails (`dict_values` is one item). |
| **CDF stream from a source re-created with `CREATE OR REPLACE`** (`readChangeFeed` + `startingVersion = 0`) | Failed with `DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE`, **also after a full refresh and with a brand-new target table**. Reason: `CREATE OR REPLACE` keeps the table **history** but writes a new **table ID**. The stream starts at version 0 (old ID) and hits a version with a different ID. "Checkpoint" in the message is misleading, the problem is the **source history**. Fix: `startingVersion` ≥ version of the last replace (`DESCRIBE HISTORY`), or `DROP TABLE` + `CREATE TABLE` (fresh history). Never re-create a source under a running stream. Side note: SDP couldn't enable CDF on the **target** (warning), because it contains `_change_type` / `_commit_version` / `_commit_timestamp`: rename them to remove the warning. |
| **SCD 2 `__START_AT` / `__END_AT` as a struct** (`sequence_by=sf.struct("_commit_version", "_commit_timestamp")`) | `__START_AT` / `__END_AT` get the **same type as `SEQUENCE BY`**: a struct in → `{"_commit_version":2,"_commit_timestamp":"..."}` out. Use a struct only when you need a tie-breaker. From CDF one column is enough: `_commit_version` (int, safest) or `_commit_timestamp` (readable dates). |
| **Pipeline graph shows `Output records: -`** after a full refresh | Silver and quarantine showed `-` although the data was written (quarantine had 45 rows). The graph metric is not reliable: check with `count(*)` or the table's **Data quality** tab. |

<br><br>

# 🟡 Basics <a id="basics"></a><br>

<br>

## Table definition: what you can set <a id="table-options"></a>

Everything you can set on a streaming table / materialized view itself (not on the source).

| Setting | Python (`@sdp.table(...)`) | SQL (`CREATE OR REFRESH STREAMING TABLE ...`) | What it does |
| --- | --- | --- | --- |
| **Name** | `name="cat.schema.t"` | `CREATE ... STREAMING TABLE cat.schema.t` | full name, otherwise pipeline default catalog / schema (Python without `name` = function name) |
| **Comment** | `comment="..."` | `COMMENT '...'` | table description in Unity Catalog |
| **Schema** | `schema="id STRING, kids INT, ..."` (DDL string or `StructType`) | `(id STRING, kids INT, ...)` after the name | fixed table schema: if the query result doesn't match, the update **fails** → silver as a "contract". Also column comments, `NOT NULL`, generated columns (`GENERATED ALWAYS AS (...)`). |
| **Expectations** | `@sdp.expect...` decorators | `CONSTRAINT name EXPECT (...) [ON VIOLATION ...]` inside `( )` | data quality rules (see [Bronze → silver](#bronze-silver)) |
| **Table properties** | `table_properties={"k": "v"}` | `TBLPROPERTIES ('k' = 'v')` | Delta / SDP properties, e.g. `pipelines.reset.allowed = false` (full refresh won't wipe it), `delta.enableChangeDataFeed = true`, UniForm |
| **Liquid clustering** | `cluster_by=["state"]` / `cluster_by_auto=True` | `CLUSTER BY (state)` / `CLUSTER BY AUTO` | data layout for faster filters (preferred over partitioning) |
| **Partitioning** | `partition_cols=["state"]` | `PARTITIONED BY (state)` | old-style layout, don't combine with clustering |
| **Private table** | `private=True` (older `temporary=True`) | `CREATE PRIVATE STREAMING TABLE` | only for use inside the pipeline, not published to the catalog |
| **Row filter / column mask** | `row_filter="ROW FILTER fn ON (col)"` | `WITH ROW FILTER fn ON (col)` / column `MASK fn` | row- / column-level security |
| **Spark config** | `spark_conf={"k": "v"}` | `SET k = v;` before the statement | Spark settings only for this table's query |

- **Python:** `@sdp.table` = table **with** a query (returns `readStream` → streaming table, `read` → materialized view). Empty target for flows: `sdp.create_streaming_table(name, ...)` takes the same settings.
- **SQL:** materialized view = `CREATE OR REFRESH MATERIALIZED VIEW`, same settings.

<br>

## Streaming table vs. AUTO CDC vs. Materialized view <a id="st-vs-cdc-vs-mv"></a>

| SDP object | Input (source) | How it refreshes | Typical use |
| --- | --- | --- | --- |
| **Streaming table** | **append-only** (new files, Kafka, append-only Delta) | each row is processed **once**, only new data | bronze ingest, silver cleaning of new records |
| **AUTO CDC**<br>(target is a streaming table) | **change records** (insert / update / delete with an order), e.g. CDC from a DB or CDF | applies the changes: **upsert / delete**, SCD 1 or SCD 2 | silver "current state" of customers, orders, change history |
| **Materialized view** | **anything**, also tables with update / delete / overwrite | the result is always correct. Recomputed (incrementally where possible, otherwise fully). | gold aggregations, joins, BI, or silver on top of a bronze that gets overwritten |

<br>

## Bronze ingestion: schema setup <a id="bronze-schema"></a>

🔶 **Databricks-specific** (Auto Loader / `read_files`)

**Three ways to set the column types**

| Way | Python (Auto Loader) | SQL (`read_files`) | Other columns | Schema evolution (new columns) |
| --- | --- | --- | --- | --- |
| **Full schema** | `.schema("id STRING, kids INT, ...")` | `schema => 'id STRING, kids INT, ...'` | — (you list all of them) | ⚠️ **off**: default mode becomes `none` |
| **Schema hints** | `.option("cloudFiles.schemaHints", "kids INT, updated_at TIMESTAMP")` | `schemaHints => 'kids INT, updated_at TIMESTAMP'` | `STRING`, or inferred if `inferColumnTypes = true` | ✅ on (`addNewColumns`) |
| **Inference** | `.option("cloudFiles.inferColumnTypes", "true")` | default in `read_files` | inferred from the file | ✅ on (`addNewColumns`) |
| *nothing set (Python)* | — | — | all `STRING` | ✅ on (`addNewColumns`) |

- **Schema hints** = type only the columns you care about, the rest stays `STRING` (Python default `inferColumnTypes = false`).
- **Full schema** switches schema evolution off: a new column (e.g. `phone`) is **not** added, it only lands in `_rescued_data`. Want typed columns **and** evolution → use **hints**, not `.schema(...)`.
- **Bad value in a typed column** (e.g. `"two"` in an `INT` column): the column gets `NULL`, the original value goes to `_rescued_data`. In a `STRING` column nothing is rescued, anything fits.
- **Two common patterns:** bronze = all `STRING`, types in silver (`try_cast` + expectations) **or** typed bronze via hints + `_rescued_data` check. Both are fine, pick one per pipeline.
- The schema is stored on the first run. Changing hints / types later needs a **full refresh** (see [Key facts](#key-facts)).

**Schema evolution modes** (what happens when a file brings a **new column**)

Python: `.option("cloudFiles.schemaEvolutionMode", "rescue")` · SQL: `schemaEvolutionMode => 'rescue'`

| Mode | Stream | New column (e.g. `address`) |
| --- | --- | --- |
| `addNewColumns` (default without a schema) | fails, then restart (SDP restarts it by itself) | added as a new column |
| `rescue` | does **not** fail | not added, the value goes to `_rescued_data` |
| `failOnNewColumns` | fails and **stays** failed | nothing, until you change the schema yourself (e.g. hints) or do a full refresh |
| `none` (default with `.schema(...)`) | does not fail | **silently ignored**, without `rescuedDataColumn` the value is lost |
| `addNewColumnsWithTypeWidening` | fails, then restart | added, and types can also widen (`INT` → `BIGINT`) |

- **`addNewColumns`**: bronze that should take everything that arrives (most common).
- **`rescue`**: the schema is a contract, you don't want new fields, but you don't want to lose them either.
- **`failOnNewColumns`**: every change of the source must be approved on purpose.

**Schema evolution: SDP vs. open source**

| | SDP + Auto Loader 🔶 | Open-source file stream 🟢 (`spark.readStream.format("csv")`) |
| --- | --- | --- |
| Schema of the stream | inferred, stored in `schemaLocation`, extended by itself (`addNewColumns`) | **required** `.schema(...)`, hard-coded, you change it in code |
| Schema of the target table | SDP updates it by itself | `.option("mergeSchema", "true")` on `writeStream` or `ALTER TABLE ... ADD COLUMN` (otherwise the write fails) |
| Restart after a new column | SDP restarts the flow by itself | job retry / restart by hand |
| New column before you change the code | — | **ignored**, the value is lost |
| Wrong type / other name | `NULL` + value in `_rescued_data` | only `NULL` (optionally whole row in `_corrupt_record`) |
| Type change / dropped column | full refresh | full refresh |

- **Rows already loaded** stay as they are (the checkpoint doesn't re-read processed files): new column = `NULL`. Lost values come back only via **full refresh** (drop table + checkpoint) or a **backfill** batch over those files + `MERGE`. Both need the original files, so don't delete landing files right after loading.
- ⚠️ **Open-source CSV `enforceSchema` (default `true`):** the header is **ignored**, columns are matched **by position**. A file without `email` would **shift the values** (`number_of_kids` lands in `email`) without any error. `.option("enforceSchema", "false")` checks the header against the schema and fails on a mismatch.
- That's why in open source (also Fabric) files are often loaded to bronze **all as `STRING`** (or whole lines as text) and the schema is handled after bronze.

**Python: typed bronze with schema hints**

```python
from pyspark import pipelines as sdp
import pyspark.sql.functions as sf

@sdp.table(name="customers_bronze")
def customers_bronze():
    return (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaHints", "number_of_kids INT, updated_at TIMESTAMP")  # typed columns, rest STRING
        .load("/Volumes/sdp_pipelines/_bronze/data_source/customers_v2/")
        .withColumns({
            "source_file":      sf.col("_metadata.file_name"),                  # hidden column, must be selected explicitly
            "file_modified_at": sf.col("_metadata.file_modification_time"),
            "ingested_at":      sf.current_timestamp(),                         # processing time, same for the whole batch
        }))
```

**SQL: the same**

```sql
CREATE OR REFRESH STREAMING TABLE customers_bronze
AS SELECT *,
  _metadata.file_name              AS source_file,
  _metadata.file_modification_time AS file_modified_at,
  current_timestamp()              AS ingested_at
FROM STREAM read_files(
  '/Volumes/sdp_pipelines/_bronze/data_source/customers_v2/',
  format           => 'csv',
  header           => true,
  inferColumnTypes => false,                                   -- read_files infers by default, switch off for STRING
  schemaHints      => 'number_of_kids INT, updated_at TIMESTAMP'
);
```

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

<br>

## Streaming joins <a id="streaming-joins"></a>

🟢 stream-snapshot and stream-stream joins come from Spark Structured Streaming (open source)

| Type | How | Main catch |
| --- | --- | --- |
| **Stream-snapshot** | `STREAM(orders)` JOIN `customers` (no `STREAM`) → streaming table | Each new row joins with the lookup table **as it is at processing time**. If the lookup changes later, rows already processed are **not updated**. |
| **Materialized view** | both tables without `STREAM` → MV | Result is always correct (recomputed), but more expensive on large data. |
| **Stream-stream** | `STREAM(a)` JOIN `STREAM(b)` → streaming table | Spark keeps rows in **state** until their match arrives. Without a **watermark** and a time condition the state grows forever. |

<br>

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

<br><br>

# 🟡 Advanced <a id="advanced"></a><br>

<br>

## Multi-flow (append flows) <a id="multi-flow"></a>

🔶 **Databricks-specific** in this form (`read_files`, Auto Loader) · 🟢 append flows are part of open-source SDP

**Idea:** several sources write into **one** streaming table, each through its own **append flow**.

**Backfill (`ONCE`):** a one-time load of **historical data**, e.g. an export from an old system in a folder that won't get new files. `INSERT INTO ONCE` (SQL) / `once=True` (Python) runs the flow only on the **first** pipeline update, again only on a **full refresh**. The read is **batch** (no `STREAM` / `spark.read`).

- **Why not `STREAM`:** it would work too (Auto Loader reads each file once), but it would be a permanent streaming flow: its own checkpoint, file tracking, and a check of the folder on every update, forever, for a folder that never changes.
- **`ONCE` / `once=True` is required for a batch read:** an append flow expects a stream. Without it the pipeline rejects the flow, or the batch runs on every update and writes the history again and again (duplicates).

**Flows exist only in SDP.** Outside a pipeline (also in Databricks SQL streaming tables, which have one query only) you build the same by hand:

| In SDP | Outside SDP (Structured Streaming + Delta) |
| --- | --- |
| several append flows into one table | several `writeStream` into the same Delta table, **each with its own `checkpointLocation`** (Delta handles concurrent appends) |
| `INSERT INTO ONCE` / `once=True` | a plain batch `INSERT INTO` / `df.write.mode("append")` that **you run once yourself** |
| flow name = its checkpoint | you manage the checkpoint yourself: its path, never shared, never deleted |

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

## Delta vs. Iceberg & UniForm <a id="uniform"></a>

🟢 Delta Lake, Iceberg and UniForm are open source (UniForm since Delta Lake 3.0) · 🔶 the Iceberg REST catalog in Unity Catalog is Databricks-specific

**Same idea:** data in **Parquet** files + a **metadata layer** on top (ACID, time travel, schema evolution). Delta and Iceberg differ only in how the metadata is stored.

![UniForm: one set of Parquet files, Delta log + Iceberg metadata](images/sdp_uniform.png)

**Enabling Iceberg reads** (table properties)

| # | Property | Why |
| --- | --- | --- |
| 1 | `'delta.enableDeletionVectors' = 'false'` | Iceberg v2 can't represent Delta's deletion vectors (soft-delete markers). Off = all deletes are hard deletes, so Iceberg clients can read the whole table. **Iceberg v2 only:** with Iceberg v3 (GA since 2026-05-21, DBR 18 LTS+) not needed. |
| 2 | `'delta.columnMapping.mode' = 'name'` | Column identifiers stay consistent between the Delta and Iceberg schemas (no schema drift). |
| 3 | `'delta.enableIcebergCompatV2' = 'true'` | Delta writes in a way compatible with Iceberg v2, so Iceberg clients read the table without converting data. |
| 4 | `'delta.universalFormat.enabledFormats' = 'iceberg'` | Turns on UniForm: Iceberg metadata is generated **asynchronously** after every Delta commit. |

**One-time setup, before any data is written.** After that the Iceberg metadata stays in sync automatically, and Snowflake, Trino, Athena… query the same Delta table.

**Limitations**

- **Read-only for Iceberg clients:** external tools only **read** via Iceberg. All writes go through Delta, you can't write to a UniForm table from Snowflake or Trino.
- **Deletion vectors must be off** (see row 1). Not needed with **Iceberg v3** (GA since 2026-05-21, DBR 18 LTS+).
- ⚠️ **Streaming tables and materialized views are excluded:** pipeline-managed tables can't have `delta.universalFormat.enabledFormats` set directly. **Newer option:** on DBR 17.3+ pipeline STs and MVs can be exposed directly to external **Iceberg v3** clients (external access to pipeline datasets).
- **Column mapping is permanent:** UniForm turns on `delta.columnMapping.mode = 'name'`, and it can't be dropped once set.
- **DBR 14.3 LTS+** for every Databricks client that writes to a UniForm table.
- **Access by name, not by path:** Iceberg metadata is generated only when the table is accessed by name.

🔗 **How this connects to [Delta sinks](#sinks):** STs and MVs can't use UniForm (Iceberg v2), so write the pipeline output with a **Delta sink** into a plain external Delta table, enable UniForm there, and Iceberg clients can read it right away. The recommended production pattern for Iceberg access from a live streaming pipeline.

<br>

## Sinks <a id="sinks"></a>

🔶 **Databricks-specific** · Python only

**Idea:** write **out of** the pipeline into something the pipeline doesn't manage: an external Delta table, Kafka, Event Hubs.

<pre style="white-space:pre"><span style="color:#569CD6">from</span> pyspark <span style="color:#569CD6">import</span> pipelines <span style="color:#569CD6">as</span> dp<br><br><span style="color:#6A9955"># 1. register the sink (where to write)</span><br>dp.<span style="color:#C586C0">create_sink</span>(<br>    name    = <span style="color:#CE9178">"my_sink"</span>,<br>    format  = <span style="color:#CE9178">"delta"</span>,<br>    options = {<span style="color:#CE9178">"tableName"</span>: <span style="color:#CE9178">"catalog.schema.table"</span>}<br>)<br><br><span style="color:#6A9955"># 2. write to the sink with an append flow</span><br><span style="color:#C586C0">@dp.append_flow</span>(name=<span style="color:#CE9178">"my_sink_flow"</span>, target=<span style="color:#CE9178">"my_sink"</span>)<br><span style="color:#569CD6">def</span> <span style="color:#C586C0">my_sink_flow</span>():<br>    <span style="color:#569CD6">return</span> spark.readStream.<span style="color:#C586C0">table</span>(<span style="color:#CE9178">"schema.source_table"</span>)</pre>

- **Two steps:** `create_sink` registers the target, `@dp.append_flow(target="my_sink")` writes into it.
- **Checkpointing** is handled automatically by the append flow.
- **Append only:** each run writes only the new records, no overwrites.
- **Python only**, no SQL equivalent.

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
