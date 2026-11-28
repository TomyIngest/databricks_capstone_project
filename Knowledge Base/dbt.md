- [🟡 Jinja ](#-jinja-)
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
- [🟡 Tests ](#-tests-)
  - [Data tests](#data-tests)

<br><br>

# 🟡 Jinja <br>

<br>

## Functions

| Command | What it does |
| --- | --- |
| `{{ source('landing', 'orders') }}` | Points to a **raw source table**, the data that comes into dbt from outside. The first value is the source `name`, the second is the table `name`. Both must be defined in the sources YAML, see [sources.yml](#sourcesyml). You don't write the catalog or schema here, dbt finds them in `sources.yml`. When compiled, `select * from {{ source('landing', 'orders') }}` becomes `select * from dbt_project.data_landing.orders`. Use it instead of writing the table name by hand. |
| `{{ ref('silver_sales') }}` | Points to **another dbt model**, by its name (the file name without `.sql`, here `silver_sales.sql`). When compiled, dbt replaces it with the full name of the table or view that the model creates, e.g. `my_catalog.silver.silver_sales`. dbt also learns from `ref()` which model depends on which, so `dbt run` runs `silver_sales` first and the models that use it after. |
| `{{ config(materialized='view') }}` | Sets the config for the model **directly in its SQL file**, at the top of the file. The same configs can also be set in `dbt_project.yml` or `properties.yml`, see [Model-specific configuration](#model-specific-configuration). |

<br>

## Macros

| Macro | What it does |
| --- | --- |
| <pre style="white-space:pre">{% <span style="color:#569CD6">macro</span> <span style="color:#C586C0">generate_schema_name</span>(custom_schema_name, node) -%}<br>    {%- <span style="color:#569CD6">set</span> default_schema = target.schema -%}<br>    {%- <span style="color:#569CD6">if</span> custom_schema_name <span style="color:#569CD6">is none</span> -%}<br>        {{ default_schema }}<br>    {%- <span style="color:#569CD6">else</span> -%}<br>        {{ default_schema }}_{{ custom_schema_name &#124; <span style="color:#C586C0">trim</span> }}<br>    {%- <span style="color:#569CD6">endif</span> -%}<br>{%- <span style="color:#569CD6">endmacro</span> %}</pre> | **Built-in macro** that decides in which schema a model is built. dbt calls it automatically for every model, you don't run it yourself.<br>• `custom_schema_name` – the schema from the config (`+schema`, `schema:` or `config(schema=...)`), e.g. `gold`.<br>• `target.schema` – the schema from `profiles.yml`.<br>• No custom schema → the model goes to `target.schema`.<br>• Custom schema → `target.schema` + `_` + custom schema.<br>E.g. with `schema: default` in `profiles.yml` and `+schema: gold`, the model is built in **`default_gold`**, not in `gold`.<br><br>Jinja syntax: `{% %}` is logic (`macro`, `set`, `if`) and writes nothing, `{{ }}` writes a value into the SQL, `-` removes empty lines and spaces from the result. |

<br><br>

# 🟡 dbt commands <br>

<br>

## Basic commands

| Command | What it does |
| --- | --- |
| `dbt compile` | Turns the models (SQL + Jinja) into plain SQL, but **runs nothing** in the database. The Jinja parts like `{{ config() }}` or `{{ ref() }}` are replaced with real SQL and table names. The result goes to the `target/compiled/` folder. Handy for checking what SQL dbt will actually send to Databricks. |
| `dbt run` | Compiles the models and **runs them** in the database: creates or replaces the tables and views (based on `materialized`). Models run in the right order, so a model that depends on another one waits for it. |
| `dbt test` | Runs the **data tests** defined in the YAML files (e.g. `unique`, `not_null` under `data_tests:`). Each test is a query that looks for bad rows: no rows found = **pass**, rows found = **fail** (or **warn** with `severity: warn`). It only checks the data, it doesn't create or change any tables. |
| `dbt build` | `dbt run` + `dbt test` **in one command** (plus seeds and snapshots). It goes model by model in the right order: builds a model, then right away runs its tests. If a test fails with **error**, the models that depend on it are **skipped**, so bad data doesn't flow further. A test with **warn** doesn't stop anything. |
| `dbt seed` | Loads the **CSV files** from the `seeds/` folder into tables in the database. Each CSV becomes one table, named after the file (`countries.csv` → `countries`). Good for small, static data like code lists or mappings, not for big data. Models use a seed with `{{ ref('countries') }}`, just like a model. The target schema is set under `seeds:` in `dbt_project.yml`, e.g. `+schema: bronze`. |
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

<br><br>

# 🟡 Tests <br>

<br>

## Data tests

| Part | Example | What it does |
| --- | --- | --- |
| **Data tests**<br>**(generic)** | <pre style="white-space:pre"><span style="color:#569CD6">tables</span>:<br>  - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">orders</span><br>    <span style="color:#569CD6">columns</span>:<br>      - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">id</span><br>        <span style="color:#569CD6">data_tests</span>:<br>          - <span style="color:#569CD6">unique</span>:<br>              <span style="color:#569CD6">config</span>:<br>                <span style="color:#569CD6">severity</span>: <span style="color:#CE9178">warn</span><br>          - <span style="color:#569CD6">not_null</span>:<br>              <span style="color:#569CD6">config</span>:<br>                <span style="color:#569CD6">severity</span>: <span style="color:#CE9178">warn</span><br>      - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">status</span><br>        <span style="color:#569CD6">data_tests</span>:<br>          - <span style="color:#569CD6">accepted_values</span>:<br>              <span style="color:#569CD6">values</span>: [<span style="color:#CE9178">'placed'</span>, <span style="color:#CE9178">'shipped'</span>, <span style="color:#CE9178">'completed'</span>, <span style="color:#CE9178">'returned'</span>]<br>      - <span style="color:#569CD6">name</span>: <span style="color:#CE9178">user_id</span><br>        <span style="color:#569CD6">data_tests</span>:<br>          - <span style="color:#569CD6">relationships</span>:<br>              <span style="color:#569CD6">to</span>: <span style="color:#CE9178">source('landing', 'users')</span><br>              <span style="color:#569CD6">field</span>: <span style="color:#CE9178">id</span></pre> | Adds tests to the **columns** of a source table. dbt has **4 built-in generic tests**: `unique`, `not_null`, `accepted_values` and `relationships`.<br>• `columns` – the list of columns, here `id`, `status` and `user_id`.<br>• `data_tests` – the tests dbt runs on the column. Older projects use the key `tests`, same thing.<br>• `unique` – no duplicates in the column.<br>• `not_null` – no `NULL` values in the column.<br>• `accepted_values` – only values from the `values` list are allowed. Here `status` can only be `placed`, `shipped`, `completed` or `returned`.<br>• `relationships` – every value must exist in another table, like a foreign key. Here every `user_id` in `orders` must exist as `id` in `users`. `to` is the other table (`source()` for a source, `ref()` for a model), `field` is the column in it.<br>• `severity: warn` – if the test fails, dbt shows only a **warning**. The default is `error`. |
| **Data tests**<br>**(singular)** | <pre style="white-space:pre"><span style="color:#6A9955">-- tests/assert_orders_quantity_positive.sql</span><br><br><span style="color:#569CD6">select</span> &#42;<br><span style="color:#569CD6">from</span> {{ <span style="color:#C586C0">source</span>(<span style="color:#CE9178">'landing'</span>, <span style="color:#CE9178">'orders'</span>) }}<br><span style="color:#569CD6">where</span> quantity &lt;= <span style="color:#B5CEA8">0</span></pre> | Your **own SQL query** for one specific check, saved as a `.sql` file in the `tests/` folder (not in `sources.yml`). The query looks for **bad rows**: here orders where `quantity` is not greater than 0.<br>• No rows returned = **pass**.<br>• Any row returned = **fail**.<br>It runs with `dbt test`, together with the generic tests. Rows with `quantity` = `NULL` are not caught here. Use `not_null` for that. |

<br>
