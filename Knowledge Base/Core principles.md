- [🟡 Connections and credentials ](#-connections-and-credentials-)
- [🟡 dbt ](#-dbt-)

<br><br>

# 🟡 Connections and credentials <br>

<br>

| Principle | In short |
| --- | --- |
| **One file, many profiles** | Connection details live in **one file per user**, outside the repo. Inside it there can be **many profiles**. The project only says **which profile** to use. |
| **dbt vs. DABs** | dbt: `~/.dbt/profiles.yml`, picked by `profile:` in `dbt_project.yml`.<br>DABs / Databricks CLI: `~/.databrickscfg`, picked by `profile:` in the target of `databricks.yml` (or `--profile`). |
| **Secrets never in Git** | Tokens stay only in these files. Both are outside the repo / in `.gitignore`. |
| **One profile per project** | Projects can share a profile, but then they write to the **same schema** and can overwrite each other. Better: own profile, own schema. |

<br><br>

# 🟡 dbt <br>

<br>

| Principle | In short |
| --- | --- |
| **Core vs. Fusion** | Same project files and commands. Core = Python, sees SQL as text, errors come from Databricks. Fusion = Rust, **understands SQL**, finds errors before running. `dbtf` = always Fusion. |
| **dbt doesn't compute** | dbt only compiles SQL and sends it to the database. Databricks does the work. |
| **`dbt init`** | Creates a **sample project** + sets up the connection in `profiles.yml`. A dbt project itself is just a folder with `dbt_project.yml` and `models/`. |
| **Lock files go to Git** | `package-lock.yml` pins the exact package versions, so everyone (incl. CI/CD) installs the same ones. |
