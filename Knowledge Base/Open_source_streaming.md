- [🟡 Batch vs. stream (`availableNow`) ](#batch-vs-stream)
- [🟡 Idempotent file reading with a checkpoint ](#checkpoint)
- [🟡 CSV traps (`header`, `enforceSchema`) ](#csv-traps)
- [🟡 Manual schema evolution ](#schema-evolution)
  - [Read CSV columns by name](#read-by-name)
- [🟡 Stream from a Delta table ](#delta-source)
- [🟡 foreachBatch + MERGE ](#foreachbatch-merge)
  - [SCD 1](#scd1)
  - [SCD 2](#scd2)
  - [SQL inside foreachBatch](#foreachbatch-sql)
  - [Schema evolution inside MERGE](#merge-schema-evolution)
- [🟡 Full refresh ](#full-refresh)

<br>

🟢 Everything here is **plain Apache Spark + Delta Lake** (`delta-spark`): no Auto Loader, no SDP, no expectations. Works the same on Databricks, Microsoft Fabric or local PySpark. SDP / Auto Loader do most of this for you, see [SDP.md](SDP.md).

```python
import pyspark.sql.functions as sf
from pyspark.sql import Window
from delta.tables import DeltaTable
```

<br><br>

# 🟡 Batch vs. stream (`availableNow`) <a id="batch-vs-stream"></a><br>

| | Batch (`spark.read` / `df.write`) | Stream (`spark.readStream` / `writeStream`) + `availableNow` |
| --- | --- | --- |
| What is read | **everything**, every run | only **new** data since the last run |
| Who remembers what was processed | **you** (high-water mark: `WHERE updated_at >= (SELECT MAX(...) FROM target)`) | the **checkpoint** |
| Rerun after a failure | `append` → duplicates, unless you handle it | safe: continues from the checkpoint |
| Runs | once, then stops | `availableNow` = processes all new data, then **stops** like a batch |
| Scheduling | job | job (the same) |

**Triggers**

| Trigger | Behavior |
| --- | --- |
| *(none)* | next micro-batch right after the previous one, **runs forever** |
| `.trigger(processingTime="1 minute")` | one micro-batch every minute, runs forever |
| `.trigger(availableNow=True)` | all available data (in several micro-batches, respects `maxFilesPerTrigger`), then **stops** |

- `availableNow` = **incremental batch**: scheduled from a job like a batch, but reads only new data like a stream. The usual choice for bronze / silver loads.
- Continuous trigger is experimental (low latency), rarely used.

<br><br>

# 🟡 Idempotent file reading with a checkpoint <a id="checkpoint"></a><br>

```python
schema = "customer_id STRING, name STRING, surname STRING, city STRING, state STRING, email STRING, number_of_kids STRING, updated_at STRING"

(spark.readStream
    .format("csv")
    .option("header", "true")
    .option("enforceSchema", "false")          # header must match the schema → fails instead of shifting values
    .schema(schema)                            # required in open source
    .load("/landing/customers/")
    .writeStream
    .format("delta")
    .option("checkpointLocation", "/checkpoints/bronze_customers")   # memory of processed files
    .trigger(availableNow=True)                # processes new files and stops, run it from a job
    .start("/delta/bronze_customers"))
```

- **Checkpoint = what was already processed** (for files: the list of file **paths**). A rerun reads only new files → no duplicates.
- A file with the **same path** is never read again, even if its content changed. A corrected file needs a **new name**.
- The checkpoint belongs to the **query** (source + sink), so it is set on `writeStream`, not on `readStream`.
- **One checkpoint per stream.** Two streams must never share a checkpoint folder.
- **Delta sink + checkpoint = exactly-once**: a micro-batch is either committed fully or retried.
- All columns `STRING` in bronze = the stream never fails on a type. Types are handled after bronze (`try_cast`).

**Useful file source options**

| Option | What it does |
| --- | --- |
| `maxFilesPerTrigger` | max number of files per micro-batch (default 1000) |
| `latestFirst` | process the newest files first (backlog catch-up) |
| `maxFileAge` | ignore files older than this (default 7 days, only relevant with `latestFirst`) |
| `cleanSource` = `archive` / `delete` | after processing, move the file to `sourceArchiveDir` or delete it (default `off`) |
| `pathGlobFilter` | only files matching a pattern, e.g. `"*.csv"` |

<br><br>

# 🟡 CSV traps (`header`, `enforceSchema`) <a id="csv-traps"></a><br>

⚠️ The open-source CSV reader matches columns **by position, never by name**.

| Option | Default | What it does |
| --- | --- | --- |
| `header` | `false` | `true` = the first row is a header, not data. Without it the header row lands in the table as data. |
| `enforceSchema` | `true` | `true` = the header is **ignored**, the schema is forced on the file by position. `false` = header names are **checked** against the schema (same positions), on a mismatch → **fails**. It never maps by name. |
| `mode` | `PERMISSIVE` | `PERMISSIVE` = bad row is kept with `NULL`s · `DROPMALFORMED` = bad row is dropped · `FAILFAST` = fails on the first bad row |
| `columnNameOfCorruptRecord` | `_corrupt_record` | whole bad row as text, only if this column is **in the schema** |

**What happens with a changed file** (schema: `..., email, number_of_kids, updated_at`)

| File | `enforceSchema = true` (default) | `enforceSchema = false` |
| --- | --- | --- |
| column missing **in the middle** (`email`) | values **shift left** (`number_of_kids` lands in `email`), last column `NULL`, **no error** | fails |
| column missing **at the end** | `NULL` | fails |
| different order of columns | values in **wrong columns**, no error | fails |
| `Name` instead of `name` | read normally (header ignored) | read normally: the check follows `spark.sql.caseSensitive` (default `false`) |
| new column at the end (`address`) | **ignored**, value lost | fails |

- Safest: `header = true` + `enforceSchema = false` → a changed file stops the stream instead of silently corrupting data.
- Auto Loader (Databricks) matches by **header name** and puts mismatches into `_rescued_data`, see [SDP.md](SDP.md).

<br><br>

# 🟡 Manual schema evolution <a id="schema-evolution"></a><br>

The schema of a file stream is **fixed when the stream starts** (`.schema(...)`, or inferred once with `spark.sql.streaming.schemaInference = true`). Nothing evolves by itself.

**Adding a new column (e.g. `address`) = change 2 places + restart**

| Place | How |
| --- | --- |
| **Stream (read)** | add `address STRING` to `.schema(...)` in code |
| **Target table (write)** | `.option("mergeSchema", "true")` on `writeStream` (column is added on the first write) **or** before: `ALTER TABLE delta.`/delta/bronze_customers` ADD COLUMN address STRING` |
| **Restart** | stop and start the stream (job retry), same checkpoint |

- Change only the stream, not the table → the **write fails** (schema enforcement: the DataFrame has a column more than the table).
- **Rows already loaded** stay as they are: new column = `NULL`. The checkpoint doesn't re-read processed files.
- Values of files processed **before** the code change are **lost** (the column was ignored). Get them back with a **full refresh** or a **backfill** (batch read of those files + `MERGE` by key). Both need the original files → don't delete landing files right after loading.
- **Type change / dropped column** can't be done with `mergeSchema`: rewrite the target (`.option("overwriteSchema", "true")` with `mode("overwrite")`) or add a new column.

<br>

## Read CSV columns by name <a id="read-by-name"></a>

The stream only reports **which files are new**, each file is then read in **batch with its own header**, so columns are selected by name.

```python
TARGET = ["customer_id", "name", "surname", "city", "state", "email", "number_of_kids", "updated_at"]

def load_by_name(batch_df, batch_id):
    files = [r.path for r in batch_df.select(sf.col("_metadata.file_path").alias("path")).distinct().collect()]
    for f in files:
        df = batch_df.sparkSession.read.option("header", "true").csv(f)   # header of this file
        cols = {c.lower(): c for c in df.columns}                         # Name → name
        out = df.select([
            (sf.col(cols[c]) if c in cols else sf.lit(None)).cast("string").alias(c)   # missing → NULL
            for c in TARGET
        ])
        out.write.format("delta").mode("append").save("/delta/bronze_customers")

(spark.readStream.format("text").load("/landing/customers/")    # only "which files arrived"
    .writeStream
    .foreachBatch(load_by_name)
    .option("checkpointLocation", "/checkpoints/bronze_customers_by_name")
    .trigger(availableNow=True)
    .start())
```

- Handles: different column order, missing column (`NULL`), different case (`lower()`).
- New column (`address`) is ignored until you add it to `TARGET` (+ `mergeSchema` on the write).
- ⚠️ Writing inside `foreachBatch` is not exactly-once by itself: a retried batch appends again. Make the write idempotent: `.option("txnAppId", "bronze_customers").option("txnVersion", batch_id)` (Delta skips a batch id it already committed), or use `MERGE`.
- This is a hand-written piece of Auto Loader.

<br><br>

# 🟡 Stream from a Delta table <a id="delta-source"></a><br>

```python
(spark.readStream
    .format("delta")
    .load("/delta/bronze_customers")            # or .table("bronze.customers")
    .writeStream
    .format("delta")
    .option("checkpointLocation", "/checkpoints/silver_customers")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .start("/delta/silver_customers"))
```

- The checkpoint tracks **table versions (commits)** of the source, not files. Each run reads only new versions.
- **Schema** comes from the Delta log, no `.schema(...)`. It is fixed at start: a new column in the source → the stream **fails**, after a restart it continues with the new schema.
- ⚠️ **The source must be append-only.** An `UPDATE`, `DELETE`, `MERGE` or overwrite in the source → the stream **fails**.

**When the source is not append-only**

| Option | What it does | Use when |
| --- | --- | --- |
| `.option("skipChangeCommits", "true")` | whole commits that rewrite existing files (`UPDATE`, `DELETE`, `MERGE`) are **skipped**, only pure appends are read | you only care about new rows (e.g. GDPR deletes in bronze) |
| **Change Data Feed** `.option("readChangeFeed", "true")` | reads the **changes** as rows (insert / update / delete) | you need to propagate updates / deletes downstream |

**Change Data Feed (CDF)**

```python
spark.sql("ALTER TABLE delta.`/delta/silver_customers` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")

(spark.readStream
    .format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", 5)               # optional, see below
    .load("/delta/silver_customers")
    .where("_change_type != 'update_preimage'") # the "before" image of an update is not needed
    .writeStream
    .foreachBatch(upsert_to_gold)               # e.g. MERGE into gold (see foreachBatch + MERGE)
    .option("checkpointLocation", "/checkpoints/gold_customers")
    .trigger(availableNow=True)
    .start())
```

- **Without `startingVersion`:** the first run returns the **whole current table** as `insert` rows (initial snapshot), after that only changes.
- **With `startingVersion`:** only changes from that version on, no snapshot. Ignored once a checkpoint exists.

| Extra column | Values |
| --- | --- |
| `_change_type` | `insert`, `update_preimage` (before), `update_postimage` (after), `delete` |
| `_commit_version` | table version of the change |
| `_commit_timestamp` | time of that version |

- Changes are recorded only **from the moment CDF is enabled**.
- Costs extra storage (`_change_data` folder), cleaned by `VACUUM` with the retention.
- Batch version: `SELECT * FROM table_changes('silver.customers', 5)`.
- Typical use: silver (updated by `MERGE`) → gold, filter out `update_preimage`.

**Other options**

| Option | What it does |
| --- | --- |
| `startingVersion` / `startingTimestamp` | where the **first** run starts (ignored once a checkpoint exists) |
| `maxFilesPerTrigger` / `maxBytesPerTrigger` | size of one micro-batch |
| `schemaTrackingLocation` | needed when the source **renames / drops** columns (column mapping), otherwise the stream fails for good |

<br><br>

# 🟡 foreachBatch + MERGE <a id="foreachbatch-merge"></a><br>

`writeStream` can only **append** (or `complete`). For upsert / delete: `foreachBatch` gives every micro-batch as a normal DataFrame, and you run a `MERGE` on it.

| | Batch `MERGE` | `foreachBatch` + `MERGE` |
| --- | --- | --- |
| What is new | you (high-water mark) | the checkpoint, the batch holds only new rows |
| Dedup | over the whole load | in **every** micro-batch (MERGE fails if 2 source rows hit 1 target row) |
| Order | — | condition `s.updated_at > t.updated_at`, a later batch can bring an older change |
| Retry | — | a batch can run again → the MERGE must be **idempotent** (same input = same result) |
| SQL inside | `spark.sql` | `batch_df.sparkSession.sql` + temp view |

```python
(spark.readStream.format("delta").load("/delta/bronze_customers_cdc")
    .writeStream
    .foreachBatch(upsert_batch)                 # your function (batch_df, batch_id)
    .option("checkpointLocation", "/checkpoints/silver_customers_scd1")
    .trigger(availableNow=True)
    .start())                                   # no .toTable(): the function writes
```

<br>

## SCD 1 <a id="scd1"></a>

Only the **latest** change per key, no history.

```python
def upsert_batch(batch_df, batch_id):
    # 1) dedup inside the batch: keep the newest change per key
    w = Window.partitionBy("customer_id").orderBy(sf.col("updated_at").desc())
    latest = batch_df.withColumn("rn", sf.row_number().over(w)).where("rn = 1").drop("rn")

    (DeltaTable.forPath(batch_df.sparkSession, "/delta/silver_customers").alias("t")
        .merge(latest.alias("s"), "t.customer_id = s.customer_id")
        .whenMatchedDelete(condition="s.operation = 'DELETE'")
        .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")   # 2) older change never overwrites a newer one
        .whenNotMatchedInsertAll(condition="s.operation != 'DELETE'")
        .execute())
```

- A late, older change is **ignored** (same as AUTO CDC SCD 1).
- Without an `operation` column: drop the two delete conditions.

<br>

## SCD 2 <a id="scd2"></a>

**Every** change as its own version (`start_at`, `end_at`, `is_current`). Several changes of one key in one batch → build the history yourself.

```python
def scd2_batch(batch_df, batch_id):
    w = Window.partitionBy("customer_id").orderBy("updated_at")

    # 1) all versions of the batch in order; end_at = start of the next version
    versions = (batch_df
        .withColumn("start_at", sf.col("updated_at"))
        .withColumn("end_at", sf.lead("updated_at").over(w))          # last version → NULL
        .withColumn("is_current", sf.col("end_at").isNull())
        .withColumn("rn", sf.row_number().over(w)))

    # 2) staging: the first version once more with merge_key → closes the current target row
    to_close  = versions.where("rn = 1").withColumn("merge_key", sf.col("customer_id"))
    to_insert = versions.withColumn("merge_key", sf.lit(None).cast("string"))   # NULL never matches → INSERT
    staged = to_close.unionByName(to_insert).drop("rn")

    # 3) one atomic MERGE: close the old row + insert all new versions
    (DeltaTable.forPath(batch_df.sparkSession, "/delta/silver_customers_scd2").alias("t")
        .merge(staged.alias("s"), "t.customer_id = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(
            condition="s.start_at > t.start_at",                       # an older change doesn't close a newer one
            set={"end_at": "s.start_at", "is_current": "false"})
        .whenNotMatchedInsert(values={
            "customer_id": "s.customer_id", "city": "s.city",
            "start_at": "s.start_at", "end_at": "s.end_at", "is_current": "s.is_current"})
        .execute())
```

Example: target has `Praha` (current), the batch brings `Brno`, `Zilina`, `Kosice`:

| city | start_at | end_at | is_current |
| --- | --- | --- | --- |
| Praha | 01-01 | **03-01** ← closed | false |
| Brno | 03-01 | 03-05 | false |
| Zilina | 03-05 | 03-09 | false |
| Kosice | 03-09 | NULL | true |

- **`lead()`** = each version ends where the next one starts, no gaps.
- **`merge_key = NULL` trick**: MERGE does one action per source row, so the first version is sent twice: once to close (match), once to insert (NULL never matches).
- **One MERGE** = atomic. UPDATE + INSERT as two writes would leave a half state after a failure.
- ⚠️ **Limit:** a late change **older** than the current row gets wrong boundaries. It would have to be inserted in the middle of the history and the neighbours recalculated. AUTO CDC (SDP) does this by itself.

<br>

## SQL inside foreachBatch <a id="foreachbatch-sql"></a>

`foreachBatch` always calls a Python function, but the logic can be SQL. Register the batch as a temp view:

```python
def scd2_batch_sql(batch_df, batch_id):
    batch_df.createOrReplaceTempView("updates")                # micro-batch → SQL view
    batch_df.sparkSession.sql("""
        MERGE INTO delta.`/delta/silver_customers_scd2` t
        USING (
            WITH v AS (
                SELECT *,
                       updated_at AS start_at,
                       lead(updated_at) OVER (PARTITION BY customer_id ORDER BY updated_at) AS end_at,
                       row_number()     OVER (PARTITION BY customer_id ORDER BY updated_at) AS rn
                FROM updates
            )
            SELECT customer_id          AS merge_key, * FROM v WHERE rn = 1    -- close the old one
            UNION ALL
            SELECT CAST(NULL AS STRING) AS merge_key, * FROM v                 -- insert all versions
        ) s
        ON t.customer_id = s.merge_key AND t.is_current
        WHEN MATCHED AND s.start_at > t.start_at THEN
            UPDATE SET end_at = s.start_at, is_current = false
        WHEN NOT MATCHED THEN
            INSERT (customer_id, city, start_at, end_at, is_current)
            VALUES (s.customer_id, s.city, s.start_at, s.end_at, s.end_at IS NULL)
    """)
```

- ⚠️ Use **`batch_df.sparkSession.sql`**, not `spark.sql`: the temp view exists only in the micro-batch's session → otherwise "table or view not found".
- SCD 1 the same way: dedup in `USING` with `QUALIFY row_number() OVER (...) = 1`, then `WHEN MATCHED ... DELETE / UPDATE SET *`, `WHEN NOT MATCHED ... INSERT *`.
- Pure SQL streaming MERGE doesn't exist (no `foreachBatch` in SQL): pure SQL = batch MERGE with a high-water mark, or `table_changes()` with your own last version.

<br>

## Schema evolution inside MERGE <a id="merge-schema-evolution"></a>

⚠️ `.option("mergeSchema", "true")` on `writeStream` does **nothing** with `foreachBatch`: you write via `MERGE`, so evolution must be enabled in the MERGE.

| Way | Syntax |
| --- | --- |
| Python (Delta 3.2+) | `.merge(...).withSchemaEvolution().whenMatched...` |
| SQL | `MERGE WITH SCHEMA EVOLUTION INTO ...` |
| Session config (any version) | `spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")` |

- Works with `UpdateAll` / `InsertAll` (`SET *` / `INSERT *`): new source columns are added to the target.
- SCD 2 above lists the columns by hand (`values={...}`) → a new column is **not** added by itself, add it to `values`, or use `whenNotMatchedInsertAll()` with a staging DataFrame that has exactly the target columns.

<br><br>

# 🟡 Full refresh <a id="full-refresh"></a><br>

Delete **both**: the result and the memory of the stream, then start the same stream again → it reads everything from the beginning.

```python
spark.sql("DROP TABLE IF EXISTS silver.customers")          # 1) target (path table: delete the folder)
# 2) checkpoint:
#    Databricks: dbutils.fs.rm("/checkpoints/silver_customers", True)
#    Fabric:     mssparkutils.fs.rm("/checkpoints/silver_customers", True)
#    local:      shutil.rmtree("/checkpoints/silver_customers")
# 3) start the same writeStream again
```

| You delete only | Result |
| --- | --- |
| the **table** | the checkpoint thinks everything is done → only new data is written, **old data missing** |
| the **checkpoint** | everything is read again and **appended** to the existing data → **duplicates** |

- Alternative without deleting: point the stream to a **new checkpoint path** (`/checkpoints/silver_customers_v2`) and overwrite the target. The old checkpoint stays as a backup.
- Full refresh of a file stream needs the **original files**. Full refresh of a Kafka stream only gets what is still in the topic retention → never full-refresh a Kafka bronze.
- In SDP this is one button (**Full refresh**) or `REFRESH STREAMING TABLE t FULL`.
