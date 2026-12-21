- [🟡 Databricks fundamentals ](#-databricks-fundamentals-)
  - [dbutils – file system](#dbutils--file-system)
- [🟡 Data Ingestion ](#-data-ingestion-)
  - [CTAS](#ctas)
  - [COPY INTO](#copy-into)
  - [Auto Loader](#auto-loader)
  - [SDP (Spark Declarative Pipelines)](#sdp-spark-declarative-pipelines)
  - [Metadata columns](#metadata-columns)
  - [Rescued data](#rescued-data)
- [🟡 Kafka Streamhouse ](#kafka)
  - [Kafka concepts](#kafka-concepts)
  - [Confluent setup (what \& why)](#kafka-setup)
  - [Databricks: connection \& secrets](#kafka-secrets)
  - [Reading from Kafka](#kafka-read)
  - [Costs \& cleanup](#kafka-costs)

<br><br>

# 🟡 Databricks fundamentals <br>

<br>

## dbutils – file system

| Command | What it does |
| --- | --- |
| `dbutils.fs.ls(path)` | Lists the content of a folder: files and subfolders. Returns a list of `FileInfo` objects (`path`, `name`, `size`, `modificationTime`). Folder names end with `/`. Wrap it in `display()` to see the result as a table, e.g. `display(dbutils.fs.ls("/Volumes/main/bronze/raw/"))`. |
| `dbutils.fs.cp(src, dst, recurse=True)` | Copies a file or a whole folder from `src` to `dst`. A single file needs no `recurse`. A folder needs `recurse=True` to copy everything inside it. The source stays where it was. E.g. `dbutils.fs.cp("/Volumes/main/bronze/raw/orders.csv", "/Volumes/main/bronze/archive/orders.csv")`. |
| `dbutils.fs.mv(src, dst, recurse=True)` | Moves a file or a whole folder from `src` to `dst`. Same as `cp`, but the source is deleted afterwards. Use `recurse=True` for folders. Handy for moving processed files from a landing folder to an archive. |
| `dbutils.fs.rm(path, recurse=True)` | Deletes a file or a folder. A folder with content needs `recurse=True`, otherwise the command fails. ⚠️ There is no recycle bin, so deleted files are gone for good. |
| `dbutils.fs.mkdirs(path)` | Creates a folder, including any missing parent folders on the way (like `mkdir -p`). If the folder already exists, nothing happens and there's no error. E.g. `dbutils.fs.mkdirs("/Volumes/main/bronze/raw/2026/11/")`. |

<br><br>

# 🟡 Data Ingestion <br>

<br>

## CTAS

🔶 **Databricks-specific:** all SQL versions (they use `read_files()`) · 🟢 **Open source (Apache Spark):** PySpark version

| Command | What it does |
| --- | --- |
| <pre style="white-space:pre"><span style="color:#569CD6">CREATE TABLE</span> new_table <span style="color:#569CD6">AS</span><br><span style="color:#569CD6">SELECT</span> &#42;<br><span style="color:#569CD6">FROM</span> <span style="color:#C586C0">read_files</span>(<br>  <span style="color:#6A9955">&lt;path_to_file(s)&gt;</span>,<br>  format =&gt; <span style="color:#CE9178">'&lt;file_type&gt;'</span>,<br>  <span style="color:#6A9955">&lt;other_format_specific_options&gt;</span><br>);</pre> | **Basic CTAS.** Creates a Delta table from the query result, the schema is inferred from the files. One-time batch load, fails if the table already exists. |
| <pre style="white-space:pre"><span style="color:#569CD6">CREATE TABLE</span> main.bronze.orders <span style="color:#569CD6">AS</span><br><span style="color:#569CD6">SELECT</span> &#42;<br><span style="color:#569CD6">FROM</span> <span style="color:#C586C0">read_files</span>(<br>  <span style="color:#CE9178">'/Volumes/main/bronze/raw/orders/'</span>,<br>  format =&gt; <span style="color:#CE9178">'csv'</span>,<br>  header =&gt; <span style="color:#569CD6">true</span>,<br>  schema =&gt; <span style="color:#CE9178">'order_id INT, customer STRING, amount DECIMAL(10,2)'</span><br>);</pre> | **Full schema.** You set the types of all columns, nothing is inferred. CTAS has no column list (`CREATE TABLE t (id INT…) AS` doesn't work), so the schema goes into `read_files`. |
| <pre style="white-space:pre"><span style="color:#569CD6">CREATE TABLE</span> main.bronze.orders <span style="color:#569CD6">AS</span><br><span style="color:#569CD6">SELECT</span> &#42;<br><span style="color:#569CD6">FROM</span> <span style="color:#C586C0">read_files</span>(<br>  <span style="color:#CE9178">'/Volumes/main/bronze/raw/orders/'</span>,<br>  format =&gt; <span style="color:#CE9178">'csv'</span>,<br>  header =&gt; <span style="color:#569CD6">true</span>,<br>  schemaHints =&gt; <span style="color:#CE9178">'amount DECIMAL(10,2)'</span><br>);</pre> | **Schema hints.** The schema is inferred, only the listed columns get the type you set. |
| <pre style="white-space:pre"><span style="color:#569CD6">CREATE TABLE</span> main.bronze.orders <span style="color:#569CD6">AS</span><br><span style="color:#569CD6">SELECT</span><br>  <span style="color:#C586C0">CAST</span>(order_id <span style="color:#569CD6">AS INT</span>) <span style="color:#569CD6">AS</span> order_id,<br>  customer,<br>  <span style="color:#C586C0">CAST</span>(amount <span style="color:#569CD6">AS DECIMAL</span>(10,2)) <span style="color:#569CD6">AS</span> amount<br><span style="color:#569CD6">FROM</span> <span style="color:#C586C0">read_files</span>(<br>  <span style="color:#CE9178">'/Volumes/main/bronze/raw/orders/'</span>,<br>  format =&gt; <span style="color:#CE9178">'csv'</span>,<br>  header =&gt; <span style="color:#569CD6">true</span><br>);</pre> | **CAST in SELECT.** Casts (and renames) columns after reading. The table gets exactly the columns from the `SELECT`. |
| <pre style="white-space:pre">df = (spark.read<br>        .<span style="color:#C586C0">format</span>(<span style="color:#CE9178">"csv"</span>)<br>        .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"header"</span>, <span style="color:#569CD6">True</span>)<br>        .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"inferSchema"</span>, <span style="color:#569CD6">True</span>)<br>        .<span style="color:#C586C0">load</span>(<span style="color:#CE9178">"/Volumes/main/bronze/raw/orders/"</span>))<br><br>df.write.<span style="color:#C586C0">saveAsTable</span>(<span style="color:#CE9178">"main.bronze.orders"</span>)</pre> | **PySpark.** There's no `read_files()`, so it's two steps: read into a DataFrame, then save as a table. Without `inferSchema`, all CSV columns are `STRING`. |

<br>

## COPY INTO

🔶 **Databricks only** (SQL only, no PySpark version)

| Command | What it does |
| --- | --- |
| <pre style="white-space:pre; min-width:350px"><span style="color:#569CD6">CREATE TABLE</span> main.bronze.orders;<br><br><span style="color:#569CD6">COPY INTO</span> main.bronze.orders<br><span style="color:#569CD6">FROM</span> <span style="color:#CE9178">'/Volumes/main/bronze/raw/orders/'</span><br><span style="color:#569CD6">FILEFORMAT</span> = <span style="color:#569CD6">CSV</span><br><span style="color:#569CD6">FORMAT_OPTIONS</span> (<span style="color:#CE9178">'header'</span> = <span style="color:#CE9178">'true'</span>, <span style="color:#CE9178">'inferSchema'</span> = <span style="color:#CE9178">'true'</span>)<br><span style="color:#569CD6">COPY_OPTIONS</span> (<span style="color:#CE9178">'mergeSchema'</span> = <span style="color:#CE9178">'true'</span>)</pre> | **Basic COPY INTO.** Loads files from a folder into an existing table. It's **idempotent**: it remembers which files it already loaded and skips them on the next run, so only new files get added. The table can be created empty, without columns. `FORMAT_OPTIONS` are options for reading the files (e.g. `'header' = 'true'`), `COPY_OPTIONS` control the load itself (e.g. `'mergeSchema' = 'true'`). |

<br>

## Auto Loader

🔶 **Databricks only** (both Python and SQL: `cloudFiles` / `read_files()`)

| Command | What it does |
| --- | --- |
| <pre style="white-space:pre">(spark<br>  .readStream<br>    .<span style="color:#C586C0">format</span>(<span style="color:#CE9178">"cloudFiles"</span>)<br>    .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"cloudFiles.format"</span>, <span style="color:#CE9178">"json"</span>)<br>    .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"cloudFiles.schemaLocation"</span>, <span style="color:#CE9178">"/Volumes/main/bronze/checkpoints/events/"</span>)<br>    .<span style="color:#C586C0">load</span>(<span style="color:#CE9178">"/Volumes/main/bronze/raw/events/"</span>)<br>  .writeStream<br>    .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"checkpointLocation"</span>, <span style="color:#CE9178">"/Volumes/main/bronze/checkpoints/events/"</span>)<br>    .<span style="color:#C586C0">trigger</span>(processingTime=<span style="color:#CE9178">"5 seconds"</span>)<br>    <span style="color:#6A9955"># .trigger(availableNow=True)   # or: process all new files and stop</span><br>    .<span style="color:#C586C0">toTable</span>(<span style="color:#CE9178">"main.bronze.events"</span>)<br>)</pre> | **Python Auto Loader.** Incremental load with Structured Streaming: each run picks up only new files. `cloudFiles.schemaLocation` stores the inferred schema and its changes, `checkpointLocation` stores which files were already processed. `trigger(processingTime="5 seconds")` keeps the stream running and checks for new files every 5 s. `trigger(availableNow=True)` processes all new files and stops (incremental batch). |
| <pre style="white-space:pre"><span style="color:#569CD6">CREATE OR REFRESH STREAMING TABLE</span><br>  main.bronze.events<br><span style="color:#569CD6">SCHEDULE EVERY</span> 1 <span style="color:#569CD6">HOUR</span><br><span style="color:#6A9955">-- TRIGGER ON UPDATE   -- or: refresh when new data arrives</span><br><span style="color:#569CD6">AS</span><br><span style="color:#569CD6">SELECT</span> &#42;<br><span style="color:#569CD6">FROM STREAM</span> <span style="color:#C586C0">read_files</span>(<br>  <span style="color:#CE9178">'/Volumes/main/bronze/raw/events/'</span>,<br>  format =&gt; <span style="color:#CE9178">'json'</span><br>);<br><br><span style="color:#6A9955">-- REFRESH STREAMING TABLE main.bronze.events;   -- manual refresh</span></pre> | **Auto Loader with SQL (streaming table).** Run in Databricks SQL, no pipeline to manage. `STREAM read_files(...)` reads only new files. The checkpoint and schema location are managed for you. `CREATE OR REFRESH` creates the table or updates it, so a rerun doesn't fail. `SCHEDULE EVERY 1 HOUR` refreshes it on a schedule. |

<br>

## SDP (Spark Declarative Pipelines)

Moved to [SDP.md](SDP.md): all SDP notes are in one place there.

<br>

## Metadata columns

🟢 **Open source (Apache Spark 3.3+):** the `_metadata` column of file sources · 🔶 also works in Databricks `read_files`, Auto Loader and `COPY INTO`

| Name | Type | Description |
| --- | --- | --- |
| `file_path` | `STRING` | File path of the input file. |
| `file_name` | `STRING` | Name of the input file along with its extension. |
| `file_size` | `LONG` | Length of the input file, in bytes. |
| `file_modification_time` | `TIMESTAMP` | Last modification timestamp of the input file. |
| `file_block_start` | `LONG` | Start offset of the block being read, in bytes. |
| `file_block_length` | `LONG` | Length of the block being read, in bytes. |

| Command | What it does |
| --- | --- |
| <pre style="white-space:pre"><span style="color:#569CD6">SELECT</span><br>  &#42;,<br>  _metadata.file_path              <span style="color:#569CD6">AS</span> source_file,<br>  _metadata.file_modification_time <span style="color:#569CD6">AS</span> file_modified_at<br><span style="color:#569CD6">FROM</span> <span style="color:#C586C0">read_files</span>(<br>  <span style="color:#CE9178">'/Volumes/main/bronze/raw/orders/'</span>,<br>  format =&gt; <span style="color:#CE9178">'csv'</span>,<br>  header =&gt; <span style="color:#569CD6">true</span><br>);<br><br><span style="color:#6A9955">-- all fields as one struct column:</span><br><span style="color:#6A9955">-- SELECT &#42;, _metadata FROM read_files(...)</span><br><br><span style="color:#6A9955">-- all fields as separate columns:</span><br><span style="color:#6A9955">-- SELECT &#42;, _metadata.&#42; FROM read_files(...)</span></pre> | **SQL.** `_metadata` is a hidden column: `SELECT *` doesn't return it, you have to name it. Pick single fields with `_metadata.<field>`. Works with `read_files`, `STREAM read_files` and `COPY INTO ... FROM (SELECT ...)`. |
| <pre style="white-space:pre"><span style="color:#569CD6">from</span> pyspark.sql.functions <span style="color:#569CD6">import</span> col<br><br>df = (spark.read<br>    .<span style="color:#C586C0">format</span>(<span style="color:#CE9178">"csv"</span>)<br>    .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"header"</span>, <span style="color:#569CD6">True</span>)<br>    .<span style="color:#C586C0">load</span>(<span style="color:#CE9178">"/Volumes/main/bronze/raw/orders/"</span>)<br>    .<span style="color:#C586C0">select</span>(<br>        <span style="color:#CE9178">"&#42;"</span>,<br>        <span style="color:#C586C0">col</span>(<span style="color:#CE9178">"_metadata.file_path"</span>).<span style="color:#C586C0">alias</span>(<span style="color:#CE9178">"source_file"</span>),<br>        <span style="color:#C586C0">col</span>(<span style="color:#CE9178">"_metadata.file_modification_time"</span>).<span style="color:#C586C0">alias</span>(<span style="color:#CE9178">"file_modified_at"</span>)<br>    ))<br><br><span style="color:#6A9955"># all fields as one struct column:  .select("&#42;", "_metadata")</span><br><span style="color:#6A9955"># all fields as separate columns:   .select("&#42;", "_metadata.&#42;")</span></pre> | **Python.** Same with `col("_metadata.<field>")`. Works with `spark.read`, `spark.readStream` and Auto Loader (`cloudFiles`). |

<br>

## Rescued data

🔶 **Databricks only** (`_rescued_data`) · 🟢 open-source Spark has only `_corrupt_record`

The `_rescued_data` column (`STRING` with JSON) catches values that don't fit the schema: wrong type, extra column, different letter case in the column name. The rest of the row loads normally. E.g. `{"amount": "abc", "_file_path": "/Volumes/.../orders_03.csv"}`.

| Method | Rescued data |
| --- | --- |
| CTAS + `read_files` | ✅ added automatically when the schema is inferred |
| Auto Loader | ✅ added automatically when the schema is inferred, with your own schema via `rescuedDataColumn` |
| SDP | ✅ (uses `read_files` / Auto Loader) |
| COPY INTO | ❌ not supported |
| `spark.read` | ✅ in Databricks via `.option("rescuedDataColumn", ...)` |

| Command | What it does |
| --- | --- |
| <pre style="white-space:pre"><span style="color:#569CD6">CREATE TABLE</span> main.bronze.orders <span style="color:#569CD6">AS</span><br><span style="color:#569CD6">SELECT</span> &#42;<br><span style="color:#569CD6">FROM</span> <span style="color:#C586C0">read_files</span>(<br>  <span style="color:#CE9178">'/Volumes/main/bronze/raw/orders/'</span>,<br>  format =&gt; <span style="color:#CE9178">'csv'</span>,<br>  header =&gt; <span style="color:#569CD6">true</span>,<br>  schema =&gt; <span style="color:#CE9178">'order_id INT, customer STRING, amount INT'</span>,<br>  rescuedDataColumn =&gt; <span style="color:#CE9178">'_rescued_data'</span><br>);<br><br><span style="color:#6A9955">-- rows where something didn't fit the schema:</span><br><span style="color:#569CD6">SELECT</span> &#42; <span style="color:#569CD6">FROM</span> main.bronze.orders <span style="color:#569CD6">WHERE</span> _rescued_data <span style="color:#569CD6">IS NOT NULL</span>;</pre> | **SQL.** With your own `schema`, you have to turn it on with `rescuedDataColumn`. With an inferred schema, `_rescued_data` is added on its own. |
| <pre style="white-space:pre">df = (spark.readStream<br>    .<span style="color:#C586C0">format</span>(<span style="color:#CE9178">"cloudFiles"</span>)<br>    .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"cloudFiles.format"</span>, <span style="color:#CE9178">"json"</span>)<br>    .<span style="color:#C586C0">schema</span>(<span style="color:#CE9178">"event_id STRING, event_type STRING, ts TIMESTAMP"</span>)<br>    .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"rescuedDataColumn"</span>, <span style="color:#CE9178">"_rescued_data"</span>)<br>    .<span style="color:#C586C0">load</span>(<span style="color:#CE9178">"/Volumes/main/bronze/raw/events/"</span>))</pre> | **Python (Auto Loader).** Same with `.option("rescuedDataColumn", ...)`. Without `.schema()`, the column is added on its own. |

| | `_rescued_data` | `_corrupt_record` |
| --- | --- | --- |
| Catches | single **values / columns** that don't fit | the **whole row** that can't be parsed at all (e.g. broken JSON) |
| Rest of the row | loads normally | other columns are `NULL` |
| Where | Databricks | open-source Spark (`columnNameOfCorruptRecord`, mode `PERMISSIVE`) |

<br>


<br><br>

# 🟡 Kafka Streamhouse <a id="kafka"></a><br>

<br>

🟢 **Apache Kafka** is open source (Apache 2.0, Apache Software Foundation) · Confluent Cloud = **managed Kafka** (paid, trial credits) · Spark reads it with the open-source Kafka source (`format("kafka")`)

## Kafka concepts <a id="kafka-concepts"></a>

| Term | Meaning |
| --- | --- |
| **Environment** | Container for clusters, keys and Schema Registry (e.g. dev / prod). |
| **Cluster** | The Kafka itself: brokers that store and deliver messages. |
| **Topic** | A named "channel" for **one kind of events** (`orders`, `users`). Different kinds of data → different topics. |
| **Partition** | A topic is split into partitions, each an **ordered append-only log**. Only for **throughput / parallelism** (one partition = one broker leader, one consumer per group), not for logical separation. Order is guaranteed **only within a partition**. Messages with the same key go to the same partition. Can be increased later, never decreased (increasing breaks the key → partition mapping). |
| **Offset** | Position of a message in a partition (0, 1, 2…). A streaming checkpoint remembers the last offset read. |
| **Retention** | How long Kafka keeps messages (e.g. 7 days), then deletes them. The lakehouse (bronze) keeps them forever. |
| **Producer / Consumer** | Writes to a topic / reads from a topic. Databricks is a consumer. |
| **Connector** | Ready-made program that moves data into / out of Kafka (Datagen, Debezium CDC, S3…). **Fully-managed** = runs in Confluent Cloud, **self-managed** = you run Kafka Connect yourself. |
| **Client** | Your own app using a Kafka library (Python, Java, Spark). |
| **API key** | Key + Secret = username + password **for the cluster** (not for one topic). "My account" = your permissions on all topics; a **service account** with ACLs = only what's needed (production). |
| **Bootstrap server** | Address of the cluster (`pkc-….confluent.cloud:9092`), the first point a client connects to. |

<br>

## Confluent setup (what & why) <a id="kafka-setup"></a>

| # | Step | Why |
| --- | --- | --- |
| 1 | Environment `default` (created automatically) | Container for everything below. One is enough for learning. |
| 2 | **Cluster Basic** | The Kafka itself. ⚠️ **Basic** has no base fee, **Standard** charges every hour even when idle. |
| 3 | **Topic** `orders`, **1 partition**, retention 1–7 days, schema **Skip** | A channel for one kind of events. 1 partition is enough for test data and keeps one global order. No infinite retention (storage costs). Schema Registry is only needed for Avro / Protobuf. |
| 4 | **Add connector → Datagen Source** (Fully-managed) | A producer without writing code: generates fake events. In the full configuration (not the quick "Launch Sample Data") you pick your own topic and format. |
| 5 | **Kafka credentials → My account → Generate API key & download** | The connector has to log in to the cluster. The Secret is shown only once: store the file outside the repo. The same key is used by Databricks. |
| 6 | Output format **JSON**, template **ORDERS**, **1 task** | JSON is easy to parse in Databricks (`from_json`), Avro / Protobuf need Schema Registry. One task = one process, enough for one partition. `max.interval 1000` ≈ 1 message / second. |
| 7 | **Topics → orders → Messages** | Check that the producer writes **before** connecting Databricks, so you know on which side a problem is. |

<br>

## Databricks: connection & secrets <a id="kafka-secrets"></a>

**1. Can the workspace reach Confluent?** (Free Edition has restricted outbound access) Just opens a network connection to port 9092, no Kafka, no login.

<pre style="white-space:pre"><span style="color:#569CD6">import</span> socket<br><br>host = <span style="color:#CE9178">"pkc-xmzwx.europe-central2.gcp.confluent.cloud"</span><br><span style="color:#569CD6">try</span>:<br>    s = socket.<span style="color:#C586C0">create_connection</span>((host, 9092), timeout=10)<br>    <span style="color:#569CD6">print</span>(<span style="color:#CE9178">"OK"</span>)<br>    s.<span style="color:#C586C0">close</span>()<br><span style="color:#569CD6">except</span> <span style="color:#569CD6">Exception</span> <span style="color:#569CD6">as</span> e:<br>    <span style="color:#569CD6">print</span>(<span style="color:#CE9178">"BLOCKED:"</span>, e)</pre>

**2. CLI login to the workspace** (OAuth in the browser, run on your PC, not in Databricks):

```bash
databricks auth login --host https://<workspace-url> --profile free_edition
```

OAuth = short-lived tokens the CLI refreshes itself (safer than a long-lived PAT). The profile is saved next to the other workspaces.

**3. Store the API key in Databricks secrets** (a vault inside the workspace, there is **no UI** for it):

```bash
databricks secrets create-scope confluent --profile free_edition
databricks secrets put-secret confluent api_key    --profile free_edition   # asks for the value
databricks secrets put-secret confluent api_secret --profile free_edition
databricks secrets list-secrets confluent --profile free_edition            # names only, never values
```

- **Scope** = a folder in the vault for one system (`confluent`, later `salesforce`…).
- The value is entered at the prompt, not in the command, so it isn't in the terminal history.
- In a notebook: `dbutils.secrets.get("confluent", "api_key")`, shown as `[REDACTED]` in outputs.
- Not the same as **GitHub secrets** (those are for GitHub Actions).

<br>

## Reading from Kafka <a id="kafka-read"></a>

<pre style="white-space:pre"><span style="color:#569CD6">from</span> pyspark.sql <span style="color:#569CD6">import</span> functions <span style="color:#569CD6">as</span> F<br><br>api_key    = dbutils.secrets.<span style="color:#C586C0">get</span>(<span style="color:#CE9178">"confluent"</span>, <span style="color:#CE9178">"api_key"</span>)<br>api_secret = dbutils.secrets.<span style="color:#C586C0">get</span>(<span style="color:#CE9178">"confluent"</span>, <span style="color:#CE9178">"api_secret"</span>)<br><span style="color:#6A9955"># --- LOGIN = boilerplate code: the same for every Confluent Cloud connection, only Key / Secret change ---</span><br><span style="color:#6A9955"># JAAS = Java Authentication and Authorization Service (standard Java login format, the Kafka client is Java)</span><br><span style="color:#6A9955"># Key = username, Secret = password; "kafkashaded." = Databricks ships the Kafka library renamed (no version conflicts)</span><br>jaas = (<br>    <span style="color:#CE9178">"kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "</span><br>    <span style="color:#CE9178">f'username="{api_key}" password="{api_secret}";'</span><br>)<br><br>raw = (spark.read.<span style="color:#C586C0">format</span>(<span style="color:#CE9178">"kafka"</span>)<br>    .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"kafka.bootstrap.servers"</span>, <span style="color:#CE9178">"pkc-xmzwx.europe-central2.gcp.confluent.cloud:9092"</span>)<br>    .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"kafka.security.protocol"</span>, <span style="color:#CE9178">"SASL_SSL"</span>)   <span style="color:#6A9955"># encrypted connection</span><br>    .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"kafka.sasl.mechanism"</span>, <span style="color:#CE9178">"PLAIN"</span>)         <span style="color:#6A9955"># login with username / password</span><br>    .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"kafka.sasl.jaas.config"</span>, jaas)<br>    .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"subscribe"</span>, <span style="color:#CE9178">"orders"</span>)<br>    .<span style="color:#C586C0">option</span>(<span style="color:#CE9178">"startingOffsets"</span>, <span style="color:#CE9178">"earliest"</span>)<br>    .<span style="color:#C586C0">load</span>())<br><br>schema = <span style="color:#CE9178">"ordertime BIGINT, orderid BIGINT, itemid STRING, orderunits DOUBLE, address STRUCT&lt;city: STRING, state: STRING, zipcode: BIGINT&gt;"</span><br><br>orders = (raw<br>    .<span style="color:#C586C0">select</span>(F.<span style="color:#C586C0">from_json</span>(F.<span style="color:#C586C0">col</span>(<span style="color:#CE9178">"value"</span>).<span style="color:#C586C0">cast</span>(<span style="color:#CE9178">"string"</span>), schema).<span style="color:#C586C0">alias</span>(<span style="color:#CE9178">"o"</span>),<br>            <span style="color:#CE9178">"topic"</span>, <span style="color:#CE9178">"partition"</span>, <span style="color:#CE9178">"offset"</span>, <span style="color:#CE9178">"timestamp"</span>)<br>    .<span style="color:#C586C0">select</span>(<span style="color:#CE9178">"o.&#42;"</span>, <span style="color:#CE9178">"topic"</span>, <span style="color:#CE9178">"partition"</span>, <span style="color:#CE9178">"offset"</span>, <span style="color:#CE9178">"timestamp"</span>))<br><br><span style="color:#C586C0">display</span>(orders)</pre>

- **`value` arrives as bytes** → `cast("string")` = JSON text → `from_json` with a schema = columns. Nested JSON objects become a `STRUCT` (`address.city`).
- **Kafka columns:** `topic`, `partition`, `offset`, `timestamp` (when the message arrived in Kafka), also `key`.
- **`spark.read`** = one-time batch read (no checkpoint), good for a first test. **`readStream`** = keeps reading new messages, the checkpoint stores the offsets.
- **`startingOffsets = earliest`** = from the oldest message still in retention (`latest` = only new ones).
- Epoch milliseconds → time: `timestamp_millis(ordertime)`.
- Confluent's lineage then shows **Connector → Topic → Consumer** (`consumer-spark-kafka-…`).

<br>

## Costs & cleanup <a id="kafka-costs"></a>

- **Cluster Standard** charges every hour it exists, also when idle (~$10 the first day). A cluster **can't be paused**, only deleted. **Basic** = no base fee.
- **Connector:** ~$0.045 / hour per task while running → **Pause** it when not used (Connectors → connector → Pause, **Resume** later).
- **Billing** (Search → Billing, or Admin & security → Billing & payment) shows credits and the expiry date. Usage shows up with a delay of hours.
- Trial: $400 credits for ~30 days. With a card entered, the card is charged **after** the credits run out or expire → **delete the cluster and connectors before the trial ends**.
- **Cloud reads from cloud, local from local:** Databricks (Free Edition or Azure) can't reach a Kafka / DB on your PC behind the router. For Databricks use Confluent + a cloud DB, local Docker only for learning.

<br>
