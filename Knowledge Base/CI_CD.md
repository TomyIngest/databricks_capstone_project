- [🟡 Environment setup ](#environment-setup)
- [🟡 CLI initialization ](#cli-initialization)
- [🟡 CLI commands ](#cli-commands)
  - [General CLI](#cli-general)
  - [Bundle commands](#cli-bundle)
- [🟡 Bundle mappings ](#bundle-mappings)
  - [resources](#mapping-resources)
  - [targets](#mapping-targets)

<br><br>

# 🟡 Environment setup <a id="environment-setup"></a><br>

<br>

| What | Why / notes |
| --- | --- |
| **Python** | Needed for local development (venv, `pytest`, Databricks Connect, `.whl` builds). Use the **same minor version as the Databricks Runtime** you target (DBR 17/18 = **3.12**), otherwise Databricks Connect refuses to connect and code behaves differently locally vs. in Databricks. Check: `python --version`. |
| **Java (JDK 17)** | Needed only to run **Spark locally** (plain `pyspark` on your machine – Spark runs on the JVM). Not needed for the Databricks CLI or Databricks Connect (those run the code on Databricks). Check: `java -version`. |
| **Databricks CLI** | Needed for everything around bundles (`bundle init / validate / deploy / run / destroy`) and for login profiles (`databricks auth login`). Must be the **new CLI** (v0.200+, today v1.x), a standalone binary – not the old `pip install databricks-cli`. Install on Windows: `winget install Databricks.DatabricksCLI`. Check: `databricks -v`. |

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
