- [🟡 Environment setup ](#environment-setup)
- [🟡 Local development environment ](#local-dev-env)
- [🟡 CLI initialization ](#cli-initialization)
- [🟡 CLI commands ](#cli-commands)
  - [General CLI](#cli-general)
  - [Bundle commands](#cli-bundle)
- [🟡 Bundle mappings ](#bundle-mappings)
  - [resources](#mapping-resources)
  - [targets](#mapping-targets)
  - [variables & substitutions](#mapping-variables)

<br><br>

# 🟡 Environment setup <a id="environment-setup"></a><br>

<br>

| What | Why / notes |
| --- | --- |
| **Python** | Needed for local development (venv, `pytest`, Databricks Connect, `.whl` builds). Use the **same minor version as the Databricks Runtime** you target (DBR 17/18 = **3.12**), otherwise Databricks Connect refuses to connect and code behaves differently locally vs. in Databricks. Check: `python --version`. |
| **Java (JDK 17)** | Needed only to run **Spark locally** (plain `pyspark` on your machine – Spark runs on the JVM). Not needed for the Databricks CLI or Databricks Connect (those run the code on Databricks). Check: `java -version`. |
| **Databricks CLI** | Needed for everything around bundles (`bundle init / validate / deploy / run / destroy`) and for login profiles (`databricks auth login`). Must be the **new CLI** (v0.200+, today v1.x), a standalone binary – not the old `pip install databricks-cli`. Install on Windows: `winget install Databricks.DatabricksCLI`. Check: `databricks -v`. |
| **Databricks Connect** | Python library that sends local PySpark code to Databricks compute (needed for running/debugging code locally, pytest, CI). Install **inside an active venv**: `pip install "databricks-connect==19.*"` – version must match the compute (serverless env 6 = 19, DBR 17.3 = `17.3.*`). Check: `pip show databricks-connect`. |

<br><br>

# 🟡 Local development environment <a id="local-dev-env"></a><br>

<br>

| Command | What it does |
| --- | --- |
| `py -3.12 -m venv .venv_dbx` | Creates a **virtual environment** (isolated Python + its own packages) in the folder `.venv_dbx`. `py` = Windows Python launcher, `-3.12` picks Python 3.12 (must match the Databricks Runtime), `-m venv` runs Python's built-in venv module. Add the folder to `.gitignore` (e.g. `.venv_*`) – it is machine-specific, never committed, and then also not synced by the bundle. |
| `.venv_dbx\Scripts\activate` (cmd / PowerShell)<br>`source .venv_dbx/Scripts/activate` (Git Bash) | **Activates** the venv in the current terminal: `python` / `pip` now point to the venv, so packages install into it, not globally. Prompt shows `(.venv_dbx)`. Works from any folder if the path to `activate` is correct. Stays active until `deactivate` or closing the terminal. PowerShell error *running scripts is disabled* → once: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`. |
| `pip install "databricks-connect==19.*"` | Installs **Databricks Connect** into the active venv – lets local Python/PySpark code run on Databricks compute (Spark operations are executed remotely, only results come back). **Version must match the compute:** serverless → by *serverless environment version* (env 6 = DB Connect 19, env 5 = 18, env 4 = 17.3, env 3 = 16.4 – all Python 3.12); classic cluster → by DBR (DBR 17.3 → `17.3.*`). `==19.*` = newest patch of 19, never 20. Quotes stop the shell from expanding `*`. Don't install `pyspark` separately in the same venv – it conflicts. |

<br><br>

# 🟡 CLI initialization <a id="cli-initialization"></a><br>

<br>

One-time setup so that the CLI on **my local PC can authenticate to a Databricks workspace**. The login is saved as a **profile** in `~/.databrickscfg` (host + auth method); every later command (`bundle deploy`, `catalogs list`…) picks the profile via `--profile <name>` (or `DEFAULT`). In the Databricks **web terminal** this is not needed – you are already logged in there.


| Command | What it does |
| --- | --- |
| `databricks configure --profile <name>` | Creates/overwrites a **profile** in `~/.databrickscfg` using a **personal access token (PAT)**. Asks for the workspace **host** (URL, e.g. `https://dbc-xxxx.cloud.databricks.com`) and the **token**. Without `--profile` it writes the `DEFAULT` profile (used when a command has no `--profile`). Alternative: `databricks auth login --host <url> --profile <name>` = OAuth login in the browser, no token to copy/store (recommended). |
| `databricks auth profiles` | Lists all profiles from `~/.databrickscfg` with their host and **Valid** = `YES` / `NO` (CLI tries to authenticate with each). Quick check that login still works. |
| `databricks auth describe --profile <name>` | Shows **how the CLI authenticates** with this profile: host, logged-in **user**, auth type (`pat`, `databricks-cli` = OAuth…) and **where each setting comes from** (config file, env variable, flag). Use it when the CLI talks to a wrong workspace/user or auth fails. |

<br><br>

# 🟡 CLI commands <a id="cli-commands"></a><br>

<br>

## General CLI <a id="cli-general"></a>

| Command | What it does |
| --- | --- |
| `databricks -v` | Prints the installed **CLI version** (same as `databricks --version`). Check it first: bundles need the new CLI (v0.200+, today v1.x); the old Python `databricks-cli` (v0.1x) has no `bundle` commands. |
| `pwd` | Shell command (not Databricks): prints the **current folder**. `bundle` commands look for `databricks.yml` in the current folder (or its parents), so check you are in the bundle root before `validate` / `deploy`. |
| `databricks catalogs list` | Lists all Unity Catalog **catalogs** you can see in the workspace (name, type, owner…). Without `--profile` it uses the `DEFAULT` profile, so usually add `--profile <name>`, e.g. `databricks catalogs list --profile free_edition`. Handy as the first test that the CLI is logged in and talks to the right workspace. |

<br>

## Bundle commands <a id="cli-bundle"></a>

| Command | What it does |
| --- | --- |
| `databricks bundle -h` | **Help** for the `bundle` command group: lists all subcommands (`init`, `validate`, `deploy`, `run`, `destroy`, `summary`, `generate`, `deployment bind`…) and global flags (`-t`, `--profile`, `--var`…). Works on any level: `databricks -h`, `databricks bundle deploy -h`. |
| `databricks bundle init` | Creates a **new bundle from a template** in the current folder. Interactive: asks for template (`default-python`, `default-sql`, `lakeflow-pipelines`, `dbt-sql`, `default-minimal`…) and details (project name, catalog…). Generates `databricks.yml`, `resources/`, `src/`, tests etc. Run once at the start of a project. |
| `databricks bundle validate -t dev` | Checks the bundle config **without changing anything** in the workspace: YAML syntax, required fields, unknown keys, resolves `${...}` variables and `include` files, checks that the target's host matches the profile. Prints the bundle name, target, workspace path and any warnings/errors. Run it before every deploy. |
| `databricks bundle deploy -t dev` | Uploads the bundle files to the target's workspace folder and **creates or updates** the resources (jobs, pipelines…) defined in `resources`. Saves a deployment state (which resource key = which job ID), so the next deploy updates the same jobs instead of creating new ones. Does **not** run anything. |
| `databricks bundle summary -t dev` | Shows **what is deployed** for the target: bundle name, target, workspace host/user/path and the list of resources with their **workspace URLs** (click to open the job/pipeline). Resources not deployed yet show no URL. Read-only. |
| `databricks bundle run -t dev <resource_key>` | **Starts** an already deployed job or pipeline, identified by its resource key (e.g. `l1_simple_dab`, not the display `name`). Waits until the run finishes and prints the result + run URL. Does **not** deploy – after code changes run `deploy` first. |
| `databricks bundle destroy -t dev` | **Deletes everything the bundle deployed** to the target: jobs, pipelines… from `resources` plus the bundle's workspace folder (files + state). Asks for confirmation (`--auto-approve` skips it). Only touches resources tracked in the state – things created outside the bundle stay. ⚠️ Deleting an SDP pipeline also drops its tables. |

<br>

**Local `.databricks/` folder** (in the bundle root, created by `validate` / `deploy`):

| Item | What it means |
| --- | --- |
| What's inside | **Local cache** per target (`.databricks/bundle/<target>/`): copy of the deployment state (which resource key = which job/pipeline ID), sync snapshot (which files were already uploaded), Terraform files, `variable-overrides.json`. Not real logs. |
| Source of truth | The **remote state** in the workspace (`<root_path>/state/`), not the local folder. Every `deploy` compares and syncs with it. |
| If deleted | Nothing breaks. Next `deploy` downloads the state from the workspace again → jobs/pipelines are **updated, not recreated**. Only the sync snapshot is lost → all files are uploaded again once. |
| Git | Always in `.gitignore` (`bundle init` adds it) – machine-specific cache, never commit. |

<br><br>

# 🟡 Bundle mappings <a id="bundle-mappings"></a><br>

<br>

## resources <a id="mapping-resources"></a>

Defines **what** the bundle creates in the workspace (jobs, pipelines, schemas…). The fields are the same as in the **Databricks REST API** payload (e.g. Jobs API `create`), only written in YAML instead of JSON.

```yaml
resources:
  jobs:                                   # resource type
    l1_simple_dab:                        # resource key (bundle-internal ID)
      name: my_job_name_l1_simple_dab     # name shown in the workspace UI
      tasks:
        - task_key: create_bronze_table
          notebook_task:
            notebook_path: ./src/create_bronze_table.py
            source: WORKSPACE
```

| Level | What it means |
| --- | --- |
| `resources:` | Top-level mapping. Optional – without it the bundle only syncs files, creates nothing. |
| Resource type (`jobs`, `pipelines`, `schemas`, `volumes`, `clusters`, `dashboards`, `apps`, …) | Groups resources of one kind. Each type maps to one REST API. |
| Resource key (`l1_simple_dab`) | Bundle-internal ID, **must be unique** within the type. Used in `databricks bundle run l1_simple_dab` and in references like `${resources.jobs.l1_simple_dab.id}`. The deployment state tracks resources by this key → **renaming the key = old job deleted, new one created** (run history is lost). |
| `name` | Display name in the workspace. Can be changed freely (job is updated, not recreated). In `mode: development` it gets a prefix `[dev <user>]`. |
| `tasks` | List (`-`) of tasks of the job. Each needs a unique `task_key`. |
| `notebook_task.notebook_path` | Path to the notebook, **relative to the YAML file where it is written**, with the file extension (`.py`, `.ipynb`). On deploy the CLI rewrites it to the synced workspace path. |
| `source: WORKSPACE` | Notebook is taken from the workspace (the files the bundle synced). The alternative `GIT` takes it from a repo defined in `git_source`. Default is `WORKSPACE` when no `git_source` is set, so it is usually omitted. |

<br>

## targets <a id="mapping-targets"></a>

Defines **where** and **how** the bundle is deployed – one entry per environment. Everything set inside a target **overrides / merges into** the top-level config (`workspace`, `resources`, `variables`, …) only for that target.

```yaml
targets:
  development:                                # target name (your choice)
    mode: development
    default: true
    workspace:
      host: https://dev.cloud.databricks.com/
  production:
    mode: production
    workspace:
      host: https://prod.cloud.databricks.com/
```

| Item | What it means |
| --- | --- |
| Target name (`development`, `production`) | Free name, selected with `-t`: `databricks bundle deploy -t production`. Common short names are `dev` / `test` / `prod`. |
| `default: true` | Target used when no `-t` is given. Max one target can be default. With several targets and no default you must always pass `-t`. |
| `workspace.host` | Workspace URL for this target. The CLI looks up a profile with the same host in `~/.databrickscfg` (or use `--profile` / `workspace.profile`). Host in the yml and in the profile must match, otherwise deploy fails. |
| `mode: development` | For personal dev work: resource names get prefix `[dev <user>]`, job schedules/triggers are **paused**, pipelines run with `development: true`, deploy goes to your home folder (`~/.bundle/<bundle>/<target>`), so every developer has an isolated copy. |
| `mode: production` | For shared/real deployments: no prefixes, schedules run, pipelines `development: false`, and the CLI adds validations (e.g. cannot override compute with `--compute-id`, warns about deploying into a personal folder without `run_as` / `permissions`). |
| No `mode` | Nothing special is applied – resources are deployed exactly as written. |

<br>

## variables & substitutions <a id="mapping-variables"></a>

Values resolved by the CLI at **validate / deploy** time. Everything is referenced with `${...}`.

<br>

**Default substitutions** – built in, nothing to define:

| Substitution | Value |
| --- | --- |
| `${bundle.name}` | `bundle.name` from `databricks.yml` |
| `${bundle.target}` | Selected target (`-t dev` → `dev`) |
| `${workspace.current_user.userName}` | Logged-in user (email) |
| `${workspace.root_path}` | Root folder of the deployment (default `~/.bundle/${bundle.name}/${bundle.target}`) |
| `${workspace.file_path}` | Folder with the synced code (default `${workspace.root_path}/files`) |
| `${resources.jobs.<key>.id}` | ID of a job deployed by this bundle – `<key>` = **resource key**, not `name` |
| `${resources.pipelines.<key>.id}` / `.name` | ID / name of a pipeline from this bundle |

**`${workspace.file_path}` in practice** – `files/` exists only **in the workspace**, created on deploy. The whole local bundle folder is uploaded into it with the **same folder structure**:

```
local                           workspace
DAB_project/                →   <root_path>/files/
├── databricks.yml              ├── databricks.yml
└── my_notebooks/nb.py          └── my_notebooks/nb.py
```

So `notebook_path: ${workspace.file_path}/my_notebooks/nb.py` = local `DAB_project/my_notebooks/nb.py`, resolved per target (e.g. dev → `/Workspace/Users/<user>/bundles_deployments/my_test_bundle/development/files/my_notebooks/nb.py`).

| Path style in `notebook_path` | Relative to | Notes |
| --- | --- | --- |
| Relative (`../../my_notebooks/nb.py`) | the **yml file** where it is written | `validate` checks that the file exists. |
| `${workspace.file_path}/my_notebooks/nb.py` | the **bundle root** (`databricks.yml`) | No `../` counting, works in every target. ⚠️ Not checked by `validate` – typo shows up only when the job runs. |
| Absolute workspace path (`/Workspace/Users/.../nb`) | – | Points to a notebook that already exists in the workspace; the bundle does **not** deploy it → missing in other workspaces. Avoid. |

<br>

**Custom variables** – declared in the top-level `variables` mapping, used as `${var.<name>}`:

```yaml
variables:
  catalog:                          # simple variable (type string by default)
    description: Target catalog
    default: dev_catalog
  my_cluster:                       # complex variable (object / list)
    description: My cluster
    type: complex
    default:
      spark_version: "15.4.x-scala2.11"
      node_type_id: "Standard_DS3_v2"
      num_workers: 2

resources:
  pipelines:
    customers_pipeline:
      catalog: ${var.catalog}       # → dev_catalog
```

| Item | What it means |
| --- | --- |
| Simple variable | Single value, type `string` by default. `default` optional – without it a value **must** be supplied, otherwise `validate` fails. |
| `type: complex` | Value is a whole structure (map / list), e.g. a full cluster definition. Referenced as one block: `new_cluster: ${var.my_cluster}`. |
| `description` | Just documentation, no effect. |
| Override per target | `targets: prod: variables: catalog: prod_catalog` → same yml, different value per environment (main use case – e.g. 1 workspace, 3 catalogs). |
| Value priority (highest first) | 1. `--var="catalog=x"` flag → 2. env variable `BUNDLE_VAR_catalog` → 3. `.databricks/bundle/<target>/variable-overrides.json` → 4. target `variables` → 5. `default`. |

<br>

**Lookup variables** – translate an object **name → its ID** at deploy time:

```yaml
variables:
  warehouse_id:
    description: SQL warehouse used by the job
    lookup:
      warehouse: "Serverless Starter Warehouse"   # name of the object

# usage: warehouse_id: ${var.warehouse_id}       → resolved to the warehouse ID
```

| Item | What it means |
| --- | --- |
| What it returns | Always the **ID** of the object with the given name. |
| Why | APIs (jobs, pipelines) need IDs, but IDs **differ per workspace** (dev cluster ≠ prod cluster). The name can be the same everywhere → one yml, correct ID resolved per target. Useful in one workspace too: if the object is deleted and recreated with the same name, it gets a new ID – lookup still finds it, a hard-coded ID breaks. Plus the yml is readable. |
| Supported types | `alert`, `cluster`, `cluster_policy`, `dashboard`, `instance_pool`, `job`, `metastore`, `notification_destination`, `pipeline`, `query`, `service_principal`, `warehouse`. |
| Not found | Object with that name does not exist in the target workspace → `validate` / `deploy` fails. |
