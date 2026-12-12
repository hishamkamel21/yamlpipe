# yamlpipe

**Declarative PySpark data pipelines, driven by YAML.**

yamlpipe lets you describe data transformations, data quality rules, and multi-stage pipelines in YAML files instead of hand-writing PySpark code. The framework compiles those YAML files into Spark SQL expressions, applies them to your DataFrames, splits good records from bad ones, and produces monitoring metrics about data quality.

> Status: `v0.1.0`, an early version built for learning and portfolio purposes. APIs may change.

---

## Table of contents

1. [Features](#features)
2. [How it works](#how-it-works)
3. [Installation](#installation)
4. [Quick start](#quick-start)
5. [Project layout](#project-layout)
6. [CLI reference](#cli-reference)
7. [Configuration concepts](#configuration-concepts)
   - [Transformation rules](#transformation-rules)
   - [Quality gates](#quality-gates)
   - [Pipelines](#pipelines)
   - [Variables and templates](#variables-and-templates)
   - [Custom functions and custom checks](#custom-functions-and-custom-checks)
8. [Data quality checks](#data-quality-checks)
9. [Monitoring metrics](#monitoring-metrics)
10. [Caching](#caching)
11. [Source code map](#source-code-map)
12. [Limitations and roadmap](#limitations-and-roadmap)

---

## Features

- **YAML-first pipelines.** Describe transformations, quality checks, and pipeline stages in YAML. The framework turns them into Spark `selectExpr` / SQL expressions.
- **Multi-stage pipelines.** Chain transformation stages and quality-gate stages in a single pipeline manifest.
- **Valid / invalid split.** A quality gate can split a DataFrame into `valid_df` and `invalid_df`, and later stages can target either side with `on_valid` / `on_invalid`.
- **Three levels of data quality.**
  - *Schema checks:* required columns, type mismatches, duplicate columns, forbidden columns.
  - *Column checks:* not null, not empty, regex, accepted values, range, length, column comparison, type checks, no future dates or times, custom checks, plus array and struct checks.
  - *Table checks:* duplicates, lookups, foreign keys, freshness.
- **Error and warning severities.** Rules can be marked as errors (record is invalid) or warnings (record is flagged but kept).
- **Monitoring metrics.** Summaries by table, by column, and by error type, returned as DataFrames.
- **Reusable building blocks.** Variables, `${col}` templates that expand across many columns, joins, and custom Python functions and checks loaded dynamically from your project.
- **Smart compilation cache.** YAML is compiled to JSON once and reused. A file is only recompiled when it, or something it depends on, changes (detected with MD5 hashes).
- **Safe under concurrency.** Cache and hash files are protected with re-entrant file locks and atomic writes.
- **Command-line tool.** `yp init`, `yp parse`, and `yp clean` manage projects and caches.

---

## How it works

```
 YAML configs                 compile                  execute on Spark
┌──────────────────┐     ┌────────────────┐      ┌──────────────────────────┐
│ transformation_  │     │  Parsers +     │      │  PipelineManager         │
│   rules/*.yml    │ ──▶ │  Registries    │ ──▶  │   ├─ TransformationMgr   │
│ quality_gate/*.yml│    │  (YAML → JSON  │      │   ├─ QualityManager      │
│ pipeline/*.yml   │     │   + SQL exprs) │      │   └─ MonitorManager      │
│ vars/*.yml       │     └───────┬────────┘      └──────────────────────────┘
└──────────────────┘             │
                          parsed/ JSON cache
                       (MD5 hash change detection)
```

1. You write YAML files for transformations, quality gates, pipelines, and variables.
2. The **parsers** and **registries** compile each YAML file into a JSON structure with ready-to-run Spark SQL expressions. The result is cached in `parsed/`.
3. At run time, `PipelineManager.run_pipeline(df, selector)` reads the pipeline manifest and runs each stage in order, calling the transformation or quality manager.
4. The result is a DataFrame, or `(valid_df, invalid_df)` when a quality gate split the data, optionally followed by metric DataFrames.

---

## Installation

Requirements: Python 3.9+ and a working PySpark setup.

```bash
git clone https://github.com/hishamkamel21/yamlpipe.git
cd yamlpipe
pip install -e .
```

Dependencies (declared in `pyproject.toml`): `pyyaml`, `pyspark`, `filelock`, `click`.

---

## Quick start

### 1. Create a project

```bash
yp init -n my_project
cd my_project
```

### 2. Describe a transformation

`yaml_configs/transformation_rules/customers.yml`

```yaml
table: customers
rules:
  - column: full_name
    expression: "trim(name)"
```

### 3. Describe a quality gate

`yaml_configs/quality_gate/customers_quality.yml`

```yaml
table: customers
schema_checks:
  - check_type: required_columns
    columns: [customer_id, name]

columns_checks:
  - column: customer_id
    check_type: not_null
    severity: error
  - for_each: [name, email]
    check_type: not_empty
    severity: warn
```

### 4. Chain them in a pipeline

`pipeline/customers_pipeline.yml`

```yaml
stages:
  - run:
      transformation_rules: customers
  - run:
      quality_gate: customers_quality
      action: split
      show_monitor_metrics: true
  - run:
      transformation_rules: customers_post_clean
      on_valid: true
```

### 5. Run it from PySpark

```python
from pyspark.sql import SparkSession
from yamlpipe.yamlpipe.core.pipline_manager import PipelineManager

spark = SparkSession.builder.appName("yamlpipe-demo").getOrCreate()
df = spark.read.parquet("data/customers")

# With action: split and show_monitor_metrics: true the result is
# (valid_df, invalid_df, *metric_dataframes)
valid_df, invalid_df, *metrics = PipelineManager.run_pipeline(
    df=df,
    selector="customers_pipeline",
    project_dir="my_project",
)
```

You can also run a single piece on its own:

```python
from yamlpipe.yamlpipe.getter import Getter
from yamlpipe.yamlpipe.core.transformation_manager import apply_transformations

rules = Getter.get_transformation_rules(selector="customers", project_dir="my_project")
out_df = apply_transformations(parsed_config=rules, df=df)
```

---

## Project layout

`yp init` creates this structure:

```
my_project/
├── project.yml                 # project name (marks the project root)
├── .gitignore                  # ignores /parsed and pipe.log
├── yaml_configs/
│   ├── transformation_rules/   # transformation YAML files
│   └── quality_gate/           # data quality YAML files
├── pipeline/                   # pipeline manifests (stages)
├── vars/                       # reusable variables
├── functions/                  # custom Python functions (map_values, fix_diff_formats)
├── custom_checks/              # custom Python quality checks
└── parsed/                     # compiled JSON cache (generated)
    ├── transformation_rules/
    ├── quality_gate/
    ├── pipeline/
    ├── vars/
    ├── quality_gate_dependencies.json
    └── transformation_rules_dependencies.json
```

Two helper functions ship with every new project in `functions/`:

- `map_values`: builds a `CASE WHEN` expression that maps lists of source values to a target value (exact match or regex).
- `fix_diff_formats`: builds a `COALESCE` over many date or timestamp formats using `TRY_TO_DATE` / `TRY_TO_TIMESTAMP`, so mixed-format columns can be normalized.

---

## CLI reference

The CLI entry point is `yp`.

| Command | Description |
|---|---|
| `yp init -n <name>` | Create a new yamlpipe project directory with the structure above. |
| `yp parse -t <target> [-s <selector>] [-p <project_dir>]` | Compile raw YAML into the JSON cache. `target` is one of `transformation_rules`, `quality_gate`, `pipeline`, `vars`. Without `-s`, every YAML file in the target folder is compiled. |
| `yp clean [-s <selector>] [-p <project_dir>]` | Remove compiled caches, locks, or hash index entries. `selector` can be `all` (default), `transformation_rules`, `quality_gate`, `vars`, `hashes`, or a specific file. |

Examples:

```bash
yp parse -t quality_gate -s customers_quality
yp parse -t pipeline
yp clean -s hashes
```

The project root is found automatically from `project.yml`, or you can pass `-p`.

---

## Configuration concepts

### Transformation rules

Files in `yaml_configs/transformation_rules/`. A file has a `table`, an optional main `alias`, and a list of `rules`. Supported rule shapes include:

- **Column expression:** `column` + `expression` (a Spark SQL expression).
- **Function call:** `call_function` (+ params) resolved from the project's `functions/` folder.
- **Multi-column templates:** `columns` / `for_each` with `${col}` in the expression.
- **Rename:** `rename`.
- **Select the rest:** `select_the_rest`, to keep all remaining columns.
- **Joins:** `join` / `joins` blocks, with their own alias, between groups of rules.
- **References:** modular configs can reference other files.

Rules are grouped into stages, and joins split the stages. Everything is applied with Spark `selectExpr`.

### Quality gates

Files in `yaml_configs/quality_gate/`. A quality gate can contain `schema_checks`, `columns_checks`, and table-level `checks` (see [Data quality checks](#data-quality-checks)). When executed, the gate:

1. applies schema checks and adds a `schema_monitor` struct column,
2. evaluates column checks into error and warning expressions,
3. evaluates table checks (including lookups and foreign keys, which use temporary views),
4. optionally persists the evaluated DataFrame (`MEMORY_AND_DISK` by default),
5. returns the data according to the chosen `action`:
   - `split`: `(valid_df, invalid_df)`
   - `keep`: the full DataFrame with the check results attached

and, when `show_monitor_metrics: true`, appends the [metric DataFrames](#monitoring-metrics).

### Pipelines

Files in `pipeline/`. A pipeline is an ordered list of `stages`. Each stage has a `run` block with either `transformation_rules` or `quality_gate`.

| Option | Applies to | Meaning |
|---|---|---|
| `transformation_rules: <name>` | stage | Run that transformation file. |
| `on_valid: true` / `on_invalid: true` | transformation stage | Run only on the valid or invalid side of an earlier split. Requires a previous quality gate with `action: split`, otherwise the pipeline raises an error. |
| `quality_gate: <name>` | stage | Run that quality gate file. |
| `action` | quality gate | `split` or `keep`. |
| `show_monitor_metrics` | quality gate | Also return monitoring metric DataFrames. |
| `persist_df` | quality gate | Persist the evaluated DataFrame. |

A pipeline can also declare `ContainVarsFrom`, `ContainTemplatesFrom`, `ContainFunctionsFrom`, and `ContainCustomChecksFrom` to list its dependencies.

### Variables and templates

- **Variables** live in `vars/*.yml` and can be referenced from other YAML files. Nested keys are accessed with dots. Some keys (for example a check's `type` or a column's `severity`) cannot be variables, and the framework raises a clear error if you try.
- **Templates** use `${col}` (or `${column}`) placeholders. A rule written once with `for_each: [a, b, c]` is expanded into one rule per column.

### Custom functions and custom checks

yamlpipe covers common cases with built-in rules, and lets you plug in your own logic as small Python files. There are two kinds:

| | Custom **function** | Custom **check** |
|---|---|---|
| Folder | `functions/` | `custom_checks/` |
| Used from | transformation rules (`call_function`) | quality gates (`check_type: custom`) |
| Python returns | a Spark SQL **expression** (string) that computes a column value | a Spark SQL **boolean condition** (string) that is `TRUE` for valid rows |
| Result | the column gets that expression | rows where the condition is false get an error or warning tag |

**Conventions (both kinds)**

1. One file per function, and the file name equals the function name: `functions/mask_email.py` must define `def mask_email(...)`.
2. The function builds and returns a **string**. It does not touch the DataFrame directly, so the result is compiled into Spark SQL and cached like any other rule.
3. Parameters from the YAML `params:` block are passed to the function as keyword arguments, so the YAML keys must match the Python argument names.
4. Changing the Python file automatically invalidates the compiled cache of every config that uses it (see [Caching](#caching)).

#### Example 1: a custom function

`functions/mask_email.py`

```python
def mask_email(col):
    """Keep the first character and the domain: ahmed@mail.com -> a***@mail.com"""
    return f"regexp_replace({col}, '(^.).*(@.*$)', '$1***$2')"
```

`functions/normalize_phone.py` (with an extra parameter)

```python
def normalize_phone(col, country_code="20"):
    """Turn 01012345678 into +201012345678"""
    return f"CONCAT('+{country_code}', regexp_replace({col}, '^0', ''))"
```

Use them in a transformation file, `yaml_configs/transformation_rules/customers.yml`:

```yaml
table: customers
rules:
  # one column
  - column: email
    call_function: mask_email
    params:
      col: email

  # the same function on several columns, using the ${col} template
  - for_each: [phone, backup_phone]
    call_function: normalize_phone
    params:
      col: "${col}"
      country_code: "20"
```

What happens: the framework loads `functions/mask_email.py`, calls `mask_email(col="email")`, gets the SQL string back, and turns it into the rule `email = regexp_replace(email, ...)`. With `for_each`, the function is called once per column and `${col}` is replaced by each column name.

Two built-in examples are generated by `yp init`: `map_values` and `fix_diff_formats`. Look at them in your new project's `functions/` folder as references.

#### Example 2: a custom check

`custom_checks/valid_egyptian_mobile.py`

```python
def valid_egyptian_mobile(col):
    """TRUE when the value looks like an Egyptian mobile number (01X + 8 digits)."""
    return f"{col} RLIKE '^01[0125][0-9]{{8}}$'"
```

`custom_checks/amount_in_range.py` (with parameters)

```python
def amount_in_range(col, min_value=0, max_value=1000000):
    """TRUE when the amount is between min_value and max_value."""
    return f"{col} BETWEEN {min_value} AND {max_value}"
```

Use them in a quality gate, `yaml_configs/quality_gate/customers_quality.yml`:

```yaml
table: customers
columns_checks:
  - column: phone
    check_type: custom
    custom_check: valid_egyptian_mobile
    severity: error

  - column: amount
    check_type: custom
    custom_check: amount_in_range
    params:
      min_value: 1
      max_value: 50000
    severity: warn
    when: "status = 'active'"   # optional: only check rows where this is true
```

What happens: the framework calls the Python function and gets a SQL condition back. Every row where the condition is **false** (and the optional `when` is true) receives an error tag such as `phone_VALID_EGYPTIAN_MOBILE_ERROR`. With `severity: error` the row goes to `invalid_df` when the gate uses `action: split`; with `severity: warn` the row is flagged but stays valid. The tags feed the [monitoring metrics](#monitoring-metrics).

Notes:

- The column is injected as the `col` argument automatically when you do not pass it in `params`, so your function should accept `col`.
- If you do not need a separate Python file, you can write the condition inline instead:

```yaml
columns_checks:
  - column: amount
    check_type: custom
    sql_expr: "amount > 0"
    name: positive_amount
    severity: error
```

#### How to use them end to end

1. Create the project: `yp init -n my_project`.
2. Add `functions/mask_email.py` and `custom_checks/valid_egyptian_mobile.py`.
3. Reference them from `yaml_configs/transformation_rules/` and `yaml_configs/quality_gate/` as shown above.
4. Compile and check the configs: `yp parse -t transformation_rules` and `yp parse -t quality_gate`.
5. Run the pipeline from Python with `PipelineManager.run_pipeline(...)`.
6. Edit a Python file and run again: only the configs that depend on it are recompiled.

---

## Data quality checks

**Schema checks:** `required_columns`, `type_mismatch`, `no_duplicate_columns`, `forbidden_exist`.

**Column checks:** `not_null`, `not_empty`, `not_null_and_not_empty`, `regex`, `accepted_values`, `range`, `length`, `compare_columns`, `is_type`, `not_future_date`, `not_future_time`, `custom`.

**Array and struct checks:** `not_empty`, `values_in_list`, `values_regex`, `values_range`, `length`, `no_nulls`, `distinct_values`.

**Table checks:** `duplicate`, `lookup`, `foreign_key` (against a table or a path, Delta by default), `freshness`.

Each check has a severity: `error` marks the row invalid, `warn` flags it but keeps it valid.

---

## Monitoring metrics

When `show_monitor_metrics: true`, the quality gate returns extra DataFrames after the data output:

| Metric DataFrame | Content |
|---|---|
| `schema_summary`, `schema_monitor_details` | Result of schema checks (passed or failed, and why). |
| `data_monitor_summary` | Overall counts for the table and batch. |
| `per_column_metrics` | Errors and warnings per column. |
| `per_error_type_metrics` | Errors and warnings grouped by rule type. |

Metrics can be tagged with a `batch_id` so runs can be compared over time.

---

## Caching

Compiling YAML is done once and reused:

1. Each YAML file (or folder) is hashed with **MD5**; hashes are stored in `parsed/parsed_hash.yml`.
2. The compiled result is stored as JSON in `parsed/<type>/<name>.json`.
3. On every request, `CacheManager.get_or_compile` checks, in order:
   - did the source YAML change?
   - is the compiled JSON missing?
   - did any referenced **variables**, **templates**, **custom functions**, or **custom checks** change?
   - do the dependency maps (`quality_gate_dependencies.json`, `transformation_rules_dependencies.json`) show drift?
4. If nothing changed it is a **cache hit** and the JSON is loaded directly. Otherwise the file is recompiled and the hashes are updated.
5. Reads and writes are protected by per-resource and global re-entrant file locks (`filelock`) and atomic writes, so parallel jobs do not corrupt the cache.

Use `yp clean` to wipe the cache and `yp parse` to rebuild it ahead of time.

---

## Source code map

| Path | Responsibility |
|---|---|
| `yamlpipe/cli/` | `init`, `parse`, `clean` commands (Click). |
| `yamlpipe/setter.py` | Creates the project scaffold. |
| `yamlpipe/getter.py` | Public accessors for compiled transformation, quality, pipeline, and variable configs. |
| `yamlpipe/cleaner.py` | Cache and hash cleanup. |
| `yamlpipe/parser/` | Turn raw YAML into compiled structures (transformations, schema, column, and table checks, pipelines). |
| `yamlpipe/registry/` | Build the SQL expressions for each transformation or check type. |
| `yamlpipe/core/pipline_manager.py` | Runs multi-stage pipelines. |
| `yamlpipe/core/transformation_manager.py` | Applies transformation rules and joins. |
| `yamlpipe/core/quality_manager.py` | Applies quality checks and splits valid and invalid data. |
| `yamlpipe/core/monitor_manager.py` | Builds the monitoring metric DataFrames. |
| `yamlpipe/core/cache_manager.py` | Hash-based compile cache with file locking. |
| `yamlpipe/core/vars_manager.py` | Variable resolution. |
| `yamlpipe/utility/` | Module loader, logger, placeholder resolver, helpers, enums. |

---

## Limitations and roadmap

- Early release (`v0.1.0`), with no automated test suite yet.
- Only PySpark DataFrames are supported as input.
- Planned: unit tests, more check types, richer examples, and a published package.

---

## Author

**Hisham Kamel**, [GitHub](https://github.com/hishamkamel21) | [LinkedIn](https://www.linkedin.com/in/hisham-kamel-276875287)
