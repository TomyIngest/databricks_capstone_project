- [🟡 Project setup ](#-project-setup-)
  - [Initialization and connection test](#initialization-and-connection-test)
- [🟡 Jinja ](#-jinja-)
  - [Basics](#basics)
  - [Variables](#variables)
  - [Control flow](#control-flow)
  - [Functions](#functions)
  - [Macros](#macros)
- [🟡 dbt commands ](#-dbt-commands-)
  - [Basic commands](#basic-commands)
  - [Node selection](#node-selection)
- [🟡 YAML configurations ](#-yaml-configurations-)
  - [Model-specific configuration](#model-specific-configuration)
  - [dbt\_project.yml](#dbt_projectyml)
  - [profiles.yml](#profilesyml)
  - [sources.yml](#sourcesyml)
  - [properties.yml](#propertiesyml)
  - [packages.yml](#packagesyml)
- [🟡 Tests ](#-tests-)
  - [Data tests](#data-tests)
  - [Unit tests](#unit-tests)
- [🟡 Models ](#-models-)
  - [Incremental](#incremental)
  - [Snapshot (SCD type 2)](#snapshot-scd-type-2)

<br><br>

# 🟡 Project setup <br>

<br>

## Initialization and connection test

| Command | What it does |
| --- | --- |
| `dbt init` | Creates a **new dbt project** in the folder where the terminal is right now, so `cd` to the right place first (e.g. `dbt_projects/`). It asks for the connection details step by step:<br>• **Host** – Databricks hostname **without** `https://` (SQL Warehouse → Connection details → Server hostname).<br>• **HTTP Path** – e.g. `/sql/1.0/warehouses/...` (same place → HTTP path).<br>• **Schema** – your own dev schema, e.g. `dbt_tomas`. This is `target.schema`: models without a custom schema go here, `+schema: silver` → `dbt_tomas_silver`. Not `default`. dbt creates the schemas itself on the first run.<br>• **Catalog** – an **existing** catalog in Databricks, e.g. `analytics_dbt`. Optional, but without it dbt uses the workspace default catalog. dbt doesn't create catalogs.<br>• **Authentication** – Personal Access Token (User settings → Developer → Access tokens; set an expiry).<br>• **Token** – ⚠️ nothing is shown while typing, like a password. Paste it **only once** (Ctrl+V) and press Enter.<br>Result:<br>• the **project folder** (`dbt_project.yml`, `models/`, `seeds/`, `macros/`…), Fusion creates the sample project `jaffle_shop`,<br>• **`~/.dbt/profiles.yml`** with the connection, **outside the project**, because it holds the token. Never commit it to Git.<br>The `profile:` in `dbt_project.yml` must match the profile name in `profiles.yml`. |
| `dbt debug` | Checks that everything is ready. Run it **inside the project folder**:<br>• `profiles.yml` and `dbt_project.yml` can be loaded,<br>• dependencies (e.g. `git`) are installed,<br>• **connection test** to Databricks: `OK` / `ERROR`.<br>`All checks passed!` = ready to work. It doesn't create anything in the database.<br>Typical error: `Invalid access token ... 403 Forbidden` → wrong token in `profiles.yml` (e.g. pasted more times). Fix it there and run `dbt debug` again. |

<br><br>

# 🟡 Jinja <br>

<br>

## Basics

| Command | What it does |
| --- | --- |
| `{{ 'Hello Jinja here' }}` | **Expression.** Jinja evaluates what's inside `{{ }}` and writes the result into the output (the compiled SQL). Here it writes the text `Hello Jinja here`. Inside can be text, a number, a variable or a function, e.g. `{{ ref('silver_sales') }}`. |
| <pre style="white-space:pre"><span style="color:#6A9955">{# Comment in Jinja #}</span><br><br><span style="color:#6A9955">{#</span><br><span style="color:#6A9955">Multi line</span><br><span style="color:#6A9955">comment</span><br><span style="color:#6A9955">in Jinja</span><br><span style="color:#6A9955">#}</span></pre> | **Comment.** Everything between `{#` and `#}` is ignored and doesn't appear in the compiled SQL at all. A SQL comment (`--`) on the other hand stays in the SQL that is sent to Databricks. Works on one line or across more lines. |
| `{%- ... -%}` | **Whitespace control.** `-` right after `{%` removes the spaces and empty lines before the tag, `-` right before `%}` removes them after the tag. Without it, every Jinja tag leaves an empty line in the compiled SQL. Works with `{{- -}}` too. |

<br>

## Variables

| Command | What it does |
| --- | --- |
| <pre style="white-space:pre">{% <span style="color:#569CD6">set</span> var1 = <span style="color:#CE9178">'Hello World'</span> -%}<br><br>{{ var1 }}</pre> | **Variable (one line).** `set` stores a value under a name, `{{ var1 }}` writes it out → `Hello World`. The value goes after `=` and can be text, a number or a list. The variable is valid **only in the file** where it is set. |
| <pre style="white-space:pre">{%- <span style="color:#569CD6">set</span> var2 -%}<br>    Hello World 2<br>{% <span style="color:#569CD6">endset</span> %}<br><br>{{ var2 }}</pre> | **Variable (block).** No `=` here: the value is **everything between `set` and `endset`**, also across more lines. The result is always **text**. Mostly used inside macros to build a SQL query. For a plain piece of SQL in one model, writing the SQL directly is clearer. |
| <pre style="white-space:pre">{% <span style="color:#569CD6">set</span> var3 = [<span style="color:#CE9178">'Hello World'</span>, <span style="color:#CE9178">'Hello again, World!'</span>] %}<br><br>{{ var3[<span style="color:#B5CEA8">1</span>] }}</pre> | **List.** Values in `[ ]`, separated by commas. `var3[1]` takes one item by its position. Positions start at **0**, so `[1]` is the **second** item → `Hello again, World!`. |

<br>

## Control flow

| Command | What it does |
| --- | --- |
| <pre style="white-space:pre">{%- <span style="color:#569CD6">set</span> temperature = <span style="color:#B5CEA8">-10</span> -%}<br><br>{%- <span style="color:#569CD6">if</span> temperature &gt; <span style="color:#B5CEA8">20</span> -%}<br>{{ <span style="color:#CE9178">'It is hot'</span> }}<br>{%- <span style="color:#569CD6">elif</span> temperature &lt; <span style="color:#B5CEA8">0</span> -%}<br>{{ <span style="color:#CE9178">'It is freezing '</span> }}<br>{%- <span style="color:#569CD6">else</span> -%}<br>{{ <span style="color:#CE9178">'It is not hot'</span> }}<br>{%- <span style="color:#569CD6">endif</span> -%}</pre> | **Condition.** Works like in Python: checks the `if`, then the `elif`, and if nothing matches, uses the `else`. Here → `It is freezing`. Must end with `{% endif %}`, Jinja doesn't use indentation like Python does. Operators: `>`, `<`, `==`, `!=`, `and`, `or`, `not`, `is none`. |
| <pre style="white-space:pre">{%- <span style="color:#569CD6">set</span> names = [<span style="color:#CE9178">'id'</span>, <span style="color:#CE9178">'quantity'</span>, <span style="color:#CE9178">'unit_price'</span>] -%}<br><br><span style="color:#569CD6">SELECT</span><br>{%- <span style="color:#569CD6">for</span> name <span style="color:#569CD6">in</span> names %}<br>  {{ name }}<br>  {%- <span style="color:#569CD6">if not</span> loop.last -%}<br>  ,<br>  {%- <span style="color:#569CD6">endif</span> -%}<br>{%- <span style="color:#569CD6">endfor</span> %}<br><span style="color:#569CD6">FROM</span> table</pre> | **Loop.** Goes through the list and writes one line for each item. Must end with `{% endfor %}`. Result: `SELECT id, quantity, unit_price FROM table`.<br>`loop` is a special variable that every `for` has:<br>• `loop.last` – `true` in the last round. `if not loop.last` = a comma after every column except the last one. Without it, `unit_price, FROM` would be a SQL error.<br>• `loop.first` – `true` in the first round.<br>• `loop.index` – position from 1, `loop.index0` – position from 0.<br>In dbt, `for` is used to **generate repeating parts of SQL**, e.g. many similar columns. |

<br>

## Functions

| Command | What it does |
| --- | --- |
| `{{ source('landing', 'orders') }}` | Points to a **raw source table**, the data that comes into dbt from outside. The first value is the source `name`, the second is the table `name`. Both must be defined in the sources YAML, see [sources.yml](#sourcesyml). You don't write the catalog or schema here, dbt finds them in `sources.yml`. When compiled, `select * from {{ source('landing', 'orders') }}` becomes `select * from dbt_project.data_landing.orders`. Use it instead of writing the table name by hand. |
| `{{ ref('silver_sales') }}` | Points to **another dbt model**, by its name (the file name without `.sql`, here `silver_sales.sql`). When compiled, dbt replaces it with the full name of the table or view that the model creates, e.g. `my_catalog.silver.silver_sales`. dbt also learns from `ref()` which model depends on which, so `dbt run` runs `silver_sales` first and the models that use it after. |
| `{{ config(materialized='view') }}` | Sets the config for the model **directly in its SQL file**, at the top of the file. The same configs can also be set in `dbt_project.yml` or `properties.yml`, see [Model-specific configuration](#model-specific-configuration). |
| <pre style="white-space:pre">{% <span style="color:#569CD6">set</span> now = modules.datetime.datetime.<span style="color:#C586C0">now</span>() %}<br>{{ now }}<br><br>{% <span style="color:#569CD6">set</span> date_today = modules.datetime.date.<span style="color:#C586C0">today</span>() %}<br>{{ date_today }}</pre> | **Date and time.** `modules` gives Jinja access to a few selected **Python modules**, `datetime` is one of them. Other Python modules can't be imported. `now()` → `2026-11-29 14:32:10.123456`, `today()` → `2026-11-29`.<br>⚠️ The value is created when dbt **compiles** the model, not in the database. It's written into the SQL as fixed text. For a load time in a model, use the database function `current_timestamp()` instead.<br>In SQL, a date as text needs quotes: `'{{ date_today }}'`. |
| <pre style="white-space:pre">{% <span style="color:#569CD6">set</span> columns = adapter.<span style="color:#C586C0">get_columns_in_relation</span>(<span style="color:#C586C0">ref</span>(<span style="color:#CE9178">'bronze_orders'</span>)) %}<br><br>{% <span style="color:#569CD6">for</span> col <span style="color:#569CD6">in</span> columns %}<br>{{ col.name }}<br>{% <span style="color:#569CD6">endfor</span> %}</pre> | **Columns of a table.** `adapter` talks to the database while dbt compiles. `get_columns_in_relation()` asks Databricks which columns the table has and returns a **list of column objects**:<br>• `{{ col }}` – the whole column object (name, data type…), not just the name.<br>• `{{ col.name }}` – only the name, e.g. `id`.<br>• `{{ col.dtype }}` – only the data type, e.g. `bigint`.<br>⚠️ The table must **already exist** in the database, otherwise there's nothing to ask.<br>Handy for generating a column list instead of writing it by hand. `dbt_utils.star` works this way, see [packages.yml](#packagesyml). |

<br>

## Macros

| Macro | What it does |
| --- | --- |
| <pre style="white-space:pre">{% <span style="color:#569CD6">macro</span> <span style="color:#C586C0">generate_schema_name</span>(custom_schema_name, node) -%}<br>    {%- <span style="color:#569CD6">set</span> default_schema = target.schema -%}<br>    {%- <span style="color:#569CD6">if</span> custom_schema_name <span style="color:#569CD6">is none</span> -%}<br>        {{ default_schema }}<br>    {%- <span style="color:#569CD6">else</span> -%}<br>        {{ default_schema }}_{{ custom_schema_name &#124; <span style="color:#C586C0">trim</span> }}<br>    {%- <span style="color:#569CD6">endif</span> -%}<br>{%- <span style="color:#569CD6">endmacro</span> %}</pre> | **Built-in macro** that decides in which schema a model is built. dbt calls it automatically for every model, you don't run it yourself.<br>• `custom_schema_name` – the schema from the config (`+schema`, `schema:` or `config(schema=...)`), e.g. `gold`.<br>• `target.schema` – the schema from `profiles.yml`.<br>• No custom schema → the model goes to `target.schema`.<br>• Custom schema → `target.schema` + `_` + custom schema.<br>E.g. with `schema: default` in `profiles.yml` and `+schema: gold`, the model is built in **`default_gold`**, not in `gold`.<br><br>Jinja syntax: `{% %}` is logic (`macro`, `set`, `if`) and writes nothing, `{{ }}` writes a value into the SQL, `-` removes empty lines and spaces from the result. |
| <pre style="white-space:pre">{% <span style="color:#569CD6">macro</span> <span style="color:#C586C0">generate_schema_name</span>(custom_schema_name, node) -%}<br>    {%- <span style="color:#569CD6">set</span> default_schema = target.schema -%}<br>    {%- <span style="color:#569CD6">if</span> custom_schema_name <span style="color:#569CD6">is none</span> -%}<br>        {{ default_schema }}<br>    {%- <span style="color:#569CD6">else</span> -%}<br>        {{ custom_schema_name &#124; <span style="color:#C586C0">trim</span> }}<br>    {%- <span style="color:#569CD6">endif</span> -%}<br>{%- <span style="color:#569CD6">endmacro</span> %}</pre> | **Overriding a built-in macro.** A macro in your `macros/` folder with the **same name** as a dbt macro replaces dbt's own. Compared to the built-in version above, only the `else` line changed: the result is just the custom schema.<br>• No custom schema → `target.schema`, e.g. `default`.<br>• `+schema: gold` → **`gold`** (not `default_gold`).<br>⚠️ dev and prod then write into the **same** schema, so a `dbt run` in dev overwrites the production tables. Fine for learning, not for production. |
| <pre style="white-space:pre"><span style="color:#6A9955">-- macros/multiply_columns_and_round.sql</span><br>{% <span style="color:#569CD6">macro</span> <span style="color:#C586C0">multiply_columns_and_round</span>(column1, column2, decimal_places=<span style="color:#B5CEA8">2</span>) -%}<br>    <span style="color:#C586C0">round</span>({{ column1 }} &#42; {{ column2 }}, {{ decimal_places }})<br>{% <span style="color:#569CD6">endmacro</span> %}<br><br><span style="color:#6A9955">-- in a model</span><br><span style="color:#569CD6">select</span><br>    {{ <span style="color:#C586C0">multiply_columns_and_round</span>(<span style="color:#CE9178">'quantity'</span>, <span style="color:#CE9178">'unit_price'</span>) }} <span style="color:#569CD6">as</span> total_amount<br><span style="color:#569CD6">from</span> {{ <span style="color:#C586C0">ref</span>(<span style="color:#CE9178">'silver_orders'</span>) }}</pre> | **Own macro.** Saved as a `.sql` file in the `macros/` folder and available in **every model** of the project (a `set` variable only in one file). The file name doesn't matter, but one macro per file, with the same name, is common.<br>• `column1`, `column2` – required parameters.<br>• `decimal_places=2` – a parameter with a **default value**, can be left out.<br>The macro computes nothing, it only **generates a piece of SQL**: the call above becomes `round(quantity * unit_price, 2) as total_amount`. With a third value, `(..., 4)` gives `round(..., 4)`.<br>⚠️ Column names go into the macro **in quotes** (`'quantity'`). Without quotes, Jinja looks for a Jinja variable `quantity`, doesn't find it, and puts an empty value into the SQL. |

<br><br>

# 🟡 dbt commands <br>

<br>

## Basic commands

| Command | What it does |
| --- | --- |
| `dbt compile` | Turns the models (SQL + Jinja) into plain SQL, but **runs nothing** in the database. The Jinja parts like `{{ config() }}` or `{{ ref() }}` are replaced with real SQL and table names. The result goes to the `target/compiled/` folder. Handy for checking what SQL dbt will actually send to Databricks. |
| `dbt run` | Compiles the models and **runs them** in the database: creates or replaces the tables and views (based on `materialized`). Models run in the right order, so a model that depends on another one waits for it. |
pos| `dbt run --full-refresh --select +bronze_orders` | Rebuilds an **incremental** model **from scratch**: drops what's in the table and loads the whole source again. `is_incremental()` is `false` during this run, so the `where` filter is skipped. Use it when the logic of the model changed or the data in the table got broken. See [Incremental](#incremental). |
| `dbt test` | Runs the **data tests** defined in the YAML files (e.g. `unique`, `not_null` under `data_tests:`). Each test is a query that looks for bad rows: no rows found = **pass**, rows found = **fail** (or **warn** with `severity: warn`). It only checks the data, it doesn't create or change any tables. |
| `dbt build` | `dbt run` + `dbt test` **in one command** (plus seeds and snapshots). It goes model by model in the right order: builds a model, then right away runs its tests. If a test fails with **error**, the models that depend on it are **skipped**, so bad data doesn't flow further. A test with **warn** doesn't stop anything. |
| `dbt seed` | Loads the **CSV files** from the `seeds/` folder into tables in the database. Each CSV becomes one table, named after the file (`countries.csv` → `countries`). Good for small, static data like code lists or mappings, not for big data. Models use a seed with `{{ ref('countries') }}`, just like a model. The target schema is set under `seeds:` in `dbt_project.yml`, e.g. `+schema: bronze`. |
| `dbt snapshot` | Runs all **snapshots** from the `snapshots/` folder. Each run compares the source with the snapshot table: new rows are inserted, changed rows get a **new version** and the old version is closed (`dbt_valid_to` is filled). `dbt run` doesn't run snapshots, `dbt build` does. See [Snapshot (SCD type 2)](#snapshot-scd-type-2). |
| `dbt deps` | Downloads the packages listed in `packages.yml` into the `dbt_packages/` folder. Run it after every change in `packages.yml`, after cloning the project and in CI/CD before `dbt build`. `dbt_packages/` is not committed to Git. `dbt clean` deletes it, so run `dbt deps` again after that. See [packages.yml](#packagesyml). |
| `dbt clean` | Deletes the folders listed under `clean-targets` in `dbt_project.yml`, usually `target/` (compiled SQL, logs of runs) and `dbt_packages/` (installed packages). Doesn't touch your models or the database. Handy for a fresh start when something looks stale. |
| `dbt source freshness` | Checks how fresh the data in the **sources** is, i.e. when new data was last loaded. dbt looks at a timestamp column (`loaded_at_field`) and compares it with the limits set under `freshness` in the sources YAML. The result for each source is **pass**, **warn** or **error**. |

<br>

## Node selection

| Command | What it does |
| --- | --- |
| `dbt run --select silver_sales` | Runs **only this one model**. A node is any object in the dbt project: model, source, seed, test… |
| `dbt run --select +silver_sales` | Runs the model **and everything it depends on** (all parents, upstream). `+` in front = go back. |
| `dbt run --select silver_sales+` | Runs the model **and everything that depends on it** (all children, downstream). `+` behind = go forward. |
| `dbt run --select silver_sales+2` | Like `silver_sales+`, but only **2 levels** down: the children and their children, no further. |
| `dbt run --exclude silver_sales` | Runs **everything except** this model. |
| `dbt run --select tag:daily` | Runs all models that have the tag `daily` (set with `tags` in the config). |
| `dbt run --select path:models/gold` | Runs **all models in a folder**, including its subfolders, so you don't have to list them one by one. The `path:` prefix can be left out (`--select models/gold`), but with it the command is clearer. |
| `dbt run --exclude path:models/bronze` | Runs **everything except** the models in a folder. |
| `dbt test --select test_type:generic` | Runs only the **generic tests** (`unique`, `not_null`, `accepted_values`, `relationships`), the ones defined in YAML. |
| `dbt test --select test_type:singular` | Runs only the **singular tests**, your own `.sql` files in the `tests/` folder. |
| `dbt test --select test_type:unit` | Runs only the **unit tests**, see [Unit tests](#unit-tests). |
| `dbt test --select config.materialized:table` | Selects nodes by a **config value**, here all models with `materialized='table'`, and runs **their tests**. Works with other configs too, e.g. `config.schema:gold`, and with other commands, e.g. `dbt run --select config.materialized:incremental`. |
| `dbt test --select source:*` | Runs the tests on **all sources** (the ones defined in `sources.yml`), no model tests. `*` means all. To narrow it: `source:landing` (one source), `source:landing.orders` (one table). |
| `dbt test --select bronze.*` | Runs the tests on **all models in the `models/bronze/` folder** (incl. subfolders). `bronze` is the folder name, `.*` means everything in it. Same result as `path:models/bronze`, just shorter. |

<br><br>

# 🟡 YAML configurations <br>

<br>

## Model-specific configuration

| Where | Example | What it does |
| --- | --- | --- |
| **dbt_project.yml** | <pre style="white-space:pre"><span style="color:#569CD6">models</span>:<br>  <span style="color:#569CD6">dbt_databricks_project</span>:<br>    <span style="color:#569CD6">+materialized</span>: <span style="color:#CE9178">table</span><br>    <span style="color:#569CD6">gold</span>:<br>      <span style="color:#569CD6">+materialized</span>: <span style="color:#CE9178">view</span><br>      <span style="color:#569CD6">+schema</span>: <span style="color:#CE9178">gold</span></pre> | Sets the config for the **whole project** or for **one folder**. Here every model in the project becomes a `table`, but models in the `models/gold/` folder become a `view` and go to the `gold` schema. |
| **models/gold/properties.yml** | <pre style="white-space:pre"><span style="color:#569CD6">version</span>: <span style="color:#B5CEA8">2</span><br><br><span style="color:#569CD6">models</span>:<br>  - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">gold_sales__daily</span><br>    <span style="color:#569CD6">config</span>:<br>      <span style="color:#569CD6">materialized</span>: <span style="color:#CE9178">table</span><br>      <span style="color:#569CD6">schema</span>: <span style="color:#CE9178">gold</span></pre> | Sets the config for **one model**, chosen by its `name`. |
| **In the model (Jinja)** | <pre style="white-space:pre">{{<br>    <span style="color:#C586C0">config</span>(<br>        materialized=<span style="color:#CE9178">'view'</span>,<br>        schema=<span style="color:#CE9178">'gold'</span><br>    )<br>}}</pre> | Sets the config **directly in the model's SQL file**, at the top of the file. |

<br>

## dbt_project.yml

| Part | Example | What it does |
| --- | --- | --- |
| **Seeds** | <pre style="white-space:pre"><span style="color:#569CD6">seeds</span>:<br>  <span style="color:#569CD6">dbt_databricks_project</span>:<br>    <span style="color:#569CD6">+schema</span>: <span style="color:#CE9178">bronze</span></pre> | Sets the config for **all seeds** in the project (the CSV files loaded by `dbt seed`). Works the same way as `models:`: the project name first, then optional subfolders of `seeds/`, configs with the `+` prefix. Here all seeds go to the `bronze` schema (with the default [generate_schema_name](#macros) e.g. `default_bronze`). |

<br>

## profiles.yml

<br>

## sources.yml

| Part | Example | What it does |
| --- | --- | --- |
| **Source definition** | <pre style="white-space:pre"><span style="color:#569CD6">version</span>: <span style="color:#B5CEA8">2</span><br><br><span style="color:#569CD6">sources</span>:<br>  - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">landing</span><br>    <span style="color:#569CD6">database</span>: <span style="color:#CE9178">dbt_project</span><br>    <span style="color:#569CD6">schema</span>: <span style="color:#CE9178">data_landing</span><br>    <span style="color:#569CD6">tables</span>:<br>      - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">orders</span><br>      - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">products</span><br>      - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">reviews</span><br>      - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">users</span></pre> | Tells dbt where the **raw tables** are, so models can use them through `{{ source() }}`.<br>• `name` – the source name you use in `source()`, here `landing`.<br>• `database` – on Databricks this is the **catalog**.<br>• `schema` – the schema with the raw tables.<br>• `tables` – the list of tables, each with its `name`.<br>So `{{ source('landing', 'orders') }}` becomes `dbt_project.data_landing.orders`. |
| **Freshness** | <pre style="white-space:pre"><span style="color:#569CD6">tables</span>:<br>  - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">orders</span><br>    <span style="color:#569CD6">config</span>:<br>      <span style="color:#569CD6">freshness</span>:<br>        <span style="color:#569CD6">warn_after</span>:<br>          <span style="color:#569CD6">count</span>: <span style="color:#B5CEA8">2000</span><br>          <span style="color:#569CD6">period</span>: <span style="color:#CE9178">day</span><br>      <span style="color:#569CD6">loaded_at_field</span>: <span style="color:#CE9178">created_at</span></pre> | Sets how fresh the data in a table should be. This config is used by `dbt source freshness`.<br>• `loaded_at_field` – the timestamp column dbt checks, here `created_at`.<br>• `warn_after` – if the newest `created_at` is older than `count` × `period` (here 2000 days), the result is **warn**. |

<br>

## properties.yml

| Rule | What it means |
| --- | --- |
| **Any number, any name** | You can have as many YAML files in `models/` (and its subfolders) as you want. dbt reads all of them. The file name doesn't matter: `properties.yml`, `schema.yml` or `_gold__models.yml` all work the same. dbt looks at the content (`models:`, `sources:`), not at the name. `models:` and `sources:` can even be in one file. |
| **One model = one YAML entry** | Each model or source can be described **in only one** YAML file. If the same model is in two files, dbt stops with a compilation error. This is true even if each file has different properties (e.g. one has the `description`, the other the tests). Everything about one model goes under one `- name:`. |
| **Levels vs. same level** | The same config on **different levels** is OK: `dbt_project.yml` → YAML → `config()` in the model, and the most specific one wins (see [Model-specific configuration](#model-specific-configuration)). The same model twice on the **same level** (two YAML files) is always an error. |

<br>

## packages.yml

| Part | Example | What it does |
| --- | --- | --- |
| **From dbt Package Hub** | <pre style="white-space:pre"><span style="color:#569CD6">packages</span>:<br>  - <span style="color:#569CD6">package</span>: <span style="color:#CE9178">dbt-labs/dbt_utils</span><br>    <span style="color:#569CD6">version</span>: <span style="color:#B5CEA8">1.3.0</span></pre> | A **package** is a dbt project someone else wrote (mostly macros and tests) that you install into your project, like `pip install` in Python. `packages.yml` sits in the project root, next to `dbt_project.yml`. Install the packages with [`dbt deps`](#basic-commands).<br>• `package` – the name on the **dbt Package Hub** (hub.getdbt.com).<br>• `version` – pins the version, so a new release can't break your project. A range also works: `[">=1.3.0", "<2.0.0"]`.<br>Macros from a package are called with the **package name as a prefix**:<br>• `{{ dbt_utils.generate_surrogate_key(['order_id', 'user_id']) }}` – one key (hash) from more columns.<br>• `{{ dbt_utils.star(from=ref('bronze_orders'), except=['_rescued_data']) }}` – all columns except the listed ones.<br>`dbt_utils` also adds more generic tests, e.g. `unique_combination_of_columns`. |
| **From Git** | <pre style="white-space:pre"><span style="color:#569CD6">packages</span>:<br>  - <span style="color:#569CD6">git</span>: <span style="color:#CE9178">"https://github.com/my-company/dbt-common.git"</span><br>    <span style="color:#569CD6">revision</span>: <span style="color:#CE9178">v1.2.0</span></pre> | Installs a package **straight from a Git repository**, e.g. a company's internal package with shared macros. Both kinds (Hub and Git) can be mixed in one `packages.yml`.<br>• `git` – the URL of the repository.<br>• `revision` – a tag, branch or commit. Pin a **tag or commit**, not a branch like `main`, otherwise the package can change without you knowing.<br>For a private repository, the access token goes into the URL through an environment variable, never straight into the file: `"https://{{ env_var('DBT_GIT_TOKEN') }}@github.com/my-company/dbt-common.git"`. |

<br>

<br><br>

# 🟡 Tests <br>

<br>

## Data tests

| Part | Example | What it does |
| --- | --- | --- |
| **Data tests**<br>**(generic)** | <pre style="white-space:pre"><span style="color:#569CD6">tables</span>:<br>  - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">orders</span><br>    <span style="color:#569CD6">columns</span>:<br>      - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">id</span><br>        <span style="color:#569CD6">data_tests</span>:<br>          - <span style="color:#569CD6">unique</span>:<br>              <span style="color:#569CD6">config</span>:<br>                <span style="color:#569CD6">severity</span>: <span style="color:#CE9178">warn</span><br>          - <span style="color:#569CD6">not_null</span>:<br>              <span style="color:#569CD6">config</span>:<br>                <span style="color:#569CD6">severity</span>: <span style="color:#CE9178">warn</span><br>      - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">status</span><br>        <span style="color:#569CD6">data_tests</span>:<br>          - <span style="color:#569CD6">accepted_values</span>:<br>              <span style="color:#569CD6">values</span>: [<span style="color:#CE9178">'placed'</span>, <span style="color:#CE9178">'shipped'</span>, <span style="color:#CE9178">'completed'</span>, <span style="color:#CE9178">'returned'</span>]<br>      - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">user_id</span><br>        <span style="color:#569CD6">data_tests</span>:<br>          - <span style="color:#569CD6">relationships</span>:<br>              <span style="color:#569CD6">to</span>: <span style="color:#CE9178">source('landing', 'users')</span><br>              <span style="color:#569CD6">field</span>: <span style="color:#CE9178">id</span></pre> | Adds tests to the **columns** of a source table. dbt has **4 built-in generic tests**: `unique`, `not_null`, `accepted_values` and `relationships`.<br>• `columns` – the list of columns, here `id`, `status` and `user_id`.<br>• `data_tests` – the tests dbt runs on the column. Older projects use the key `tests`, same thing.<br>• `unique` – no duplicates in the column.<br>• `not_null` – no `NULL` values in the column.<br>• `accepted_values` – only values from the `values` list are allowed. Here `status` can only be `placed`, `shipped`, `completed` or `returned`.<br>• `relationships` – every value must exist in another table, like a foreign key. Here every `user_id` in `orders` must exist as `id` in `users`. `to` is the other table (`source()` for a source, `ref()` for a model), `field` is the column in it.<br>• `severity: warn` – if the test fails, dbt shows only a **warning**. The default is `error`. |
| **Data tests**<br>**(singular)** | <pre style="white-space:pre"><span style="color:#6A9955">-- tests/assert_orders_quantity_positive.sql</span><br><br><span style="color:#569CD6">select</span> &#42;<br><span style="color:#569CD6">from</span> {{ <span style="color:#C586C0">source</span>(<span style="color:#CE9178">'landing'</span>, <span style="color:#CE9178">'orders'</span>) }}<br><span style="color:#569CD6">where</span> quantity &lt;= <span style="color:#B5CEA8">0</span></pre> | Your **own SQL query** for one specific check, saved as a `.sql` file in the `tests/` folder (not in `sources.yml`). The query looks for **bad rows**: here orders where `quantity` is not greater than 0.<br>• No rows returned = **pass**.<br>• Any row returned = **fail**.<br>It runs with `dbt test`, together with the generic tests. Rows with `quantity` = `NULL` are not caught here. Use `not_null` for that. |
| **Data tests**<br>**(custom generic)** | <pre style="white-space:pre"><span style="color:#6A9955">-- tests/generic/assert_non_negative.sql</span><br>{% <span style="color:#569CD6">test</span> <span style="color:#C586C0">assert_non_negative</span>(model, column_name) %}<br><br><span style="color:#569CD6">select</span> &#42;<br><span style="color:#569CD6">from</span> {{ model }}<br><span style="color:#569CD6">where</span> {{ column_name }} &lt; <span style="color:#B5CEA8">0</span><br><br>{% <span style="color:#569CD6">endtest</span> %}<br><br><span style="color:#6A9955"># usage in YAML</span><br><span style="color:#569CD6">columns</span>:<br>  - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">quantity</span><br>    <span style="color:#569CD6">data_tests</span>:<br>      - <span style="color:#CE9178">assert_non_negative</span></pre> | Your **own generic test**: written once, then used in YAML on any column of any model, like `unique` or `not_null`.<br>• `{% test name(...) %} ... {% endtest %}` – the definition, similar to a macro.<br>• `model` and `column_name` – dbt fills them in from where the test is used in YAML. Here `model` = the model or source, `column_name` = `quantity`.<br>• The query looks for **bad rows**, like a singular test: no rows = **pass**, any row = **fail**.<br>• Saved in `tests/generic/` (or in `macros/`).<br>Singular vs. custom generic: a singular test has the table and column **hard-coded** and checks one thing. A custom generic test takes them as **parameters** and can be reused anywhere. |

<br>

## Unit tests

| Part | Example | What it does |
| --- | --- | --- |
| **Unit test** | <pre style="white-space:pre"><span style="color:#6A9955"># models/silver/_silver.yml</span><br><span style="color:#569CD6">version</span>: <span style="color:#B5CEA8">2</span><br><br><span style="color:#569CD6">unit_tests</span>:<br>  - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">test_order_amount_calc</span><br>    <span style="color:#569CD6">model</span>: <span style="color:#CE9178">silver_orders</span><br>    <span style="color:#569CD6">given</span>:<br>      - <span style="color:#569CD6">input</span>: <span style="color:#CE9178">ref('bronze_orders')</span><br>        <span style="color:#569CD6">format</span>: <span style="color:#CE9178">csv</span><br>        <span style="color:#569CD6">rows</span>: &#124;<br>          <span style="color:#CE9178">id,quantity,unit_price</span><br>          <span style="color:#CE9178">1,10,100.00</span><br>          <span style="color:#CE9178">2,2,5.00</span><br>    <span style="color:#569CD6">expect</span>:<br>      <span style="color:#569CD6">format</span>: <span style="color:#CE9178">csv</span><br>      <span style="color:#569CD6">rows</span>: &#124;<br>        <span style="color:#CE9178">id,order_amount</span><br>        <span style="color:#CE9178">1,1000.00</span><br>        <span style="color:#CE9178">2,10.00</span></pre> | Tests the **SQL logic of a model** on **fake input rows**, not the real data. Here: is `order_amount = quantity * unit_price`?<br>• `model` – the model whose SQL is tested (`silver_orders.sql`). Just a reference, nothing is created or changed.<br>• `given` → `input` – which input of the model is replaced with fake rows. Must match the `ref()` / `source()` in the model's SQL. dbt turns the rows into a CTE and uses it instead of the real table. The model reads from more tables → one `input` for **each** of them (unused ones: `rows: []`).<br>• `expect` – what the model's `select` should return. dbt runs the SQL on the fake rows and compares the result with it.<br>• `rows: &#124;` – YAML text on more lines, here in CSV format.<br>• Column names: in `given` the columns of the **input table**, in `expect` the columns of the **model's output**. List only the columns you need: missing input columns are `NULL`, missing output columns are not compared.<br>• ⚠️ dbt takes the **data types** from the real input table, so `bronze_orders` must already exist in the database.<br>• Defined in YAML in `models/` (since dbt 1.8). Runs with `dbt test`. `dbt build` runs it **before** building the model, so wrong logic never gets into the table.<br>Data test vs. unit test: a data test checks the **real data** in a table, a unit test checks the **logic** of the SQL. |
| **format** | <pre style="white-space:pre"><span style="color:#6A9955"># format: dict (default)</span><br><span style="color:#569CD6">rows</span>:<br>  - {<span style="color:#569CD6">id</span>: <span style="color:#B5CEA8">1</span>, <span style="color:#569CD6">quantity</span>: <span style="color:#B5CEA8">10</span>, <span style="color:#569CD6">unit_price</span>: <span style="color:#B5CEA8">100.00</span>}<br>  - {<span style="color:#569CD6">id</span>: <span style="color:#B5CEA8">2</span>, <span style="color:#569CD6">quantity</span>: <span style="color:#B5CEA8">2</span>, <span style="color:#569CD6">unit_price</span>: <span style="color:#B5CEA8">5.00</span>}<br><br><span style="color:#6A9955"># format: csv</span><br><span style="color:#569CD6">format</span>: <span style="color:#CE9178">csv</span><br><span style="color:#569CD6">rows</span>: &#124;<br>  <span style="color:#CE9178">id,quantity,unit_price</span><br>  <span style="color:#CE9178">1,10,100.00</span><br><br><span style="color:#6A9955"># format: sql</span><br><span style="color:#569CD6">format</span>: <span style="color:#CE9178">sql</span><br><span style="color:#569CD6">rows</span>: &#124;<br>  <span style="color:#569CD6">select</span> <span style="color:#B5CEA8">1</span> <span style="color:#569CD6">as</span> id, <span style="color:#B5CEA8">10</span> <span style="color:#569CD6">as</span> quantity, <span style="color:#B5CEA8">100.00</span> <span style="color:#569CD6">as</span> unit_price</pre> | `format` says **how the rows are written** in `rows`:<br>• `dict` – each row as a YAML dictionary. The **default**, used when `format` is missing.<br>• `csv` – CSV text: the first line has the column names, then the values. Shorter for more rows.<br>• `sql` – a SQL `select` (more rows with `union all`). For data types that can't be written in `dict` or `csv`. |

<br><br>

# 🟡 Models <br>

<br>

## Incremental

| Part | Example | What it does |
| --- | --- | --- |
| **Incremental model**<br>**(bronze_orders.sql)** | <pre style="white-space:pre">{{<br>    <span style="color:#C586C0">config</span>(<br>        <span style="color:#569CD6">materialized</span>=<span style="color:#CE9178">'incremental'</span><br>    )<br>}}<br><br><span style="color:#569CD6">select</span> &#42;<br><span style="color:#569CD6">from</span> {{ <span style="color:#C586C0">source</span>(<span style="color:#CE9178">'landing'</span>, <span style="color:#CE9178">'orders_incremental'</span>) }}<br><br>{% <span style="color:#569CD6">if</span> <span style="color:#C586C0">is_incremental</span>() %}<br><br><span style="color:#569CD6">where</span> created_at &gt; (<span style="color:#569CD6">select</span> <span style="color:#C586C0">coalesce</span>(<span style="color:#C586C0">max</span>(created_at), <span style="color:#CE9178">'1900-01-01'</span>) <span style="color:#569CD6">from</span> {{ <span style="color:#C586C0">this</span> }})<br><br>{% <span style="color:#569CD6">endif</span> %}</pre> | A table that is **not rebuilt** on every run. dbt only **adds the new rows** to it. Good for big tables where loading everything every time would be slow.<br>• `materialized='incremental'` – makes the model incremental.<br>• **First run** (the table doesn't exist yet) – `is_incremental()` is `false`, the `where` is skipped, the whole source is loaded and the table is created.<br>• **Every next run** – `is_incremental()` is `true`, the `where` is added, so only rows newer than the newest `created_at` already in the table are inserted.<br>• `{{ this }}` – the model's **own table** (what's already loaded), not the source.<br>• `coalesce(..., '1900-01-01')` – a safety net: if the table is empty, `max()` returns `NULL` and a comparison with `NULL` would return no rows.<br>• To rebuild it from scratch, run `dbt run --full-refresh`, see [Basic commands](#basic-commands). |
| **Incremental model**<br>**(unique_key)** | <pre style="white-space:pre">{{<br>    <span style="color:#C586C0">config</span>(<br>        <span style="color:#569CD6">materialized</span>=<span style="color:#CE9178">'incremental'</span>,<br>        <span style="color:#569CD6">unique_key</span>=<span style="color:#CE9178">'id'</span><br>    )<br>}}<br><br><span style="color:#569CD6">select</span> &#42;<br><span style="color:#569CD6">from</span> {{ <span style="color:#C586C0">source</span>(<span style="color:#CE9178">'landing'</span>, <span style="color:#CE9178">'orders_incremental'</span>) }}<br><br>{% <span style="color:#569CD6">if</span> <span style="color:#C586C0">is_incremental</span>() %}<br><br><span style="color:#569CD6">where</span> created_at &gt; (<span style="color:#569CD6">select</span> <span style="color:#C586C0">coalesce</span>(<span style="color:#C586C0">max</span>(created_at), <span style="color:#CE9178">'1900-01-01'</span>) <span style="color:#569CD6">from</span> {{ <span style="color:#C586C0">this</span> }})<br><br>{% <span style="color:#569CD6">endif</span> %}</pre> | Same as above, but existing rows are **updated** instead of added again.<br>• `unique_key='id'` – the column that identifies a row. For each new row from the source dbt checks if its `id` already exists in the table:<br>&nbsp;&nbsp;– **exists** → the row is **updated** (overwritten),<br>&nbsp;&nbsp;– **doesn't exist** → the row is **inserted**.<br>• Without `unique_key` new rows are only **appended**, so a changed order with the same `id` ends up as a **duplicate**.<br>• On Databricks dbt does this with `MERGE INTO`.<br>• ⚠️ Only rows that pass the `where` filter get to the merge. If an order changes in the source but its `created_at` stays the same, the filter skips it and it's never updated. For updates, filter by an `updated_at` column instead. |

<br>

## Snapshot (SCD type 2)

| Part | Example | What it does |
| --- | --- | --- |
| **Snapshot**<br>**(snapshots/orders_snapshot_timestamp.sql)** | <pre style="white-space:pre">{% <span style="color:#569CD6">snapshot</span> orders_snapshot_timestamp %}<br><br>    {{<br>        <span style="color:#C586C0">config</span>(<br>            <span style="color:#569CD6">target_schema</span>=<span style="color:#CE9178">'snapshots'</span>,<br>            <span style="color:#569CD6">strategy</span>=<span style="color:#CE9178">'timestamp'</span>,<br>            <span style="color:#569CD6">unique_key</span>=<span style="color:#CE9178">'id'</span>,<br>            <span style="color:#569CD6">updated_at</span>=<span style="color:#CE9178">'updated_at'</span><br>        )<br>    }}<br><br>    <span style="color:#569CD6">select</span> &#42; <span style="color:#569CD6">from</span> {{ <span style="color:#C586C0">source</span>(<span style="color:#CE9178">'landing'</span>, <span style="color:#CE9178">'orders'</span>) }}<br><br>{% <span style="color:#569CD6">endsnapshot</span> %}</pre> | Keeps the **full history** of changes in a table (SCD type 2). An incremental model with `unique_key` **overwrites** the old row. A snapshot **keeps** it and adds a new version.<br>• Saved as a `.sql` file in the **`snapshots/`** folder, not in `models/`. Run with `dbt snapshot`.<br>• `target_schema` – the schema where the snapshot table is created, any name. ⚠️ In this (older) syntax it is used **as is**, it doesn't go through `generate_schema_name`. All developers sharing one catalog write to the same schema.<br>• `strategy` – how dbt finds out that a row changed, see below.<br>• `unique_key` – identifies the row. Can also be a list: `['order_id', 'line_id']`. ⚠️ Must be **really unique** in the source, otherwise the snapshot breaks. Put a `unique` test on the source.<br>• `updated_at` – the timestamp column used by the `timestamp` strategy.<br>• Other models use it with `{{ ref('orders_snapshot_timestamp') }}`, like a model. |
| **Strategy** | <pre style="white-space:pre"><span style="color:#6A9955">-- strategy='timestamp'</span><br><span style="color:#569CD6">strategy</span>=<span style="color:#CE9178">'timestamp'</span>,<br><span style="color:#569CD6">updated_at</span>=<span style="color:#CE9178">'updated_at'</span><br><br><span style="color:#6A9955">-- strategy='check'</span><br><span style="color:#569CD6">strategy</span>=<span style="color:#CE9178">'check'</span>,<br><span style="color:#569CD6">check_cols</span>=[<span style="color:#CE9178">'status'</span>, <span style="color:#CE9178">'amount'</span>]   <span style="color:#6A9955">-- or 'all'</span></pre> | There are **2 strategies**:<br>• `timestamp` – a row changed if its `updated_at` is newer than in the snapshot. **Preferred**: fast and gives the real time of the change. Needs a reliable `updated_at` in the source.<br>• `check` – a row changed if any column from `check_cols` has a different value. For sources **without** `updated_at`. `'all'` compares all columns, slow on wide tables. The time of the change is the **time of the snapshot run**, not the real one.<br>⚠️ A snapshot only sees the source **as it is at the moment of the run**. If a row changes 3 times between two runs, only the last state is saved, with **both** strategies. For every change you need a CDC / change-log source and build SCD2 in a model. |
| **Technical columns** | <pre style="white-space:pre">id &#124; status  &#124; dbt_valid_from &#124; dbt_valid_to<br>5  &#124; placed  &#124; 2026-11-01     &#124; 2026-11-03<br>5  &#124; shipped &#124; 2026-11-03     &#124; <span style="color:#569CD6">null</span></pre> | dbt adds 4 columns to the snapshot table:<br>• `dbt_scd_id` – a hash of `unique_key` + `updated_at`. Unique for **each version** of a row, works as a surrogate key (e.g. `product_sk` in a fact table).<br>• `dbt_updated_at` – with `timestamp` the `updated_at` from the source, with `check` the time of the snapshot run.<br>• `dbt_valid_from` – since when this version is valid (same value as `dbt_updated_at`).<br>• `dbt_valid_to` – until when it was valid. `null` = the **current** version. Equals the `dbt_valid_from` of the next version, so the intervals follow each other with no gaps.<br>Current state of the table: `where dbt_valid_to is null`. |

<br>
