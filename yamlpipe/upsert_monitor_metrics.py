import json
import os
import uuid
from typing import Dict, List, Optional
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from yamlpipe.utility.logger import find_project_root


METRIC_KEYS: List[str] = [
    "data_summary",
    "per_column",
    "per_error_type",
    "schema_monitor_summary",
    "schema_monitor_details",
]

DEFAULT_MERGE_KEYS_BY_METRIC: Dict[str, List[str]] = {
    "per_column": ["batch_id", "table", "column", "error_type", "severity"],
    "per_error_type": ["batch_id", "column", "error_type"],
}


def build_metrics_mapping(
    data_summary: Optional[DataFrame] = None,
    per_column: Optional[DataFrame] = None,
    per_error_type: Optional[DataFrame] = None,
    schema_monitor_summary: Optional[DataFrame] = None,
    schema_monitor_details: Optional[DataFrame] = None,
) -> Dict[str, DataFrame]:
    """Builds a mapping_dict containing only non-None metric DataFrames."""
    candidates = {
        "data_summary": data_summary,
        "per_column": per_column,
        "per_error_type": per_error_type,
        "schema_monitor_summary": schema_monitor_summary,
        "schema_monitor_details": schema_monitor_details,
    }
    return {k: v for k, v in candidates.items() if v is not None}


def _load_pipe_project(project_json_path: str) -> Dict[str, object]:
    """Loads pipe_project.json once into memory and ensures expected structure."""
    if os.path.exists(project_json_path):
        with open(project_json_path, "r", encoding="utf-8") as f:
            data = json.load(f) or {}
    else:
        data = {}

    if not isinstance(data, dict):
        data = {}

    project_section = data.get("project")
    if not isinstance(project_section, dict):
        project_section = {}
        data["project"] = project_section

    if "name" not in project_section:
        project_section["name"] = os.path.basename(os.path.dirname(os.path.abspath(project_json_path)))

    monitor_metrics = project_section.get("monitor_metrics")
    if not isinstance(monitor_metrics, dict):
        monitor_metrics = {k: None for k in METRIC_KEYS}
        project_section["monitor_metrics"] = monitor_metrics
    else:
        for k in METRIC_KEYS:
            monitor_metrics.setdefault(k, None)

    return data


def _save_pipe_project_atomic(project_json_path: str, project_data: Dict[str, object]) -> None:
    """Atomically writes updated pipe_project.json."""
    parent_dir = os.path.dirname(os.path.abspath(project_json_path))
    os.makedirs(parent_dir, exist_ok=True)
    tmp_path = f"{project_json_path}.tmp.{os.getpid()}_{uuid.uuid4().hex}"
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(project_data, f, indent=4, ensure_ascii=False)
        os.replace(tmp_path, project_json_path)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def _resolve_merge_keys(metric_key: str, default_merge_keys: List[str]) -> List[str]:
    """Resolves merge keys per metric, keeping data_summary on default_merge_keys."""
    if metric_key == "data_summary":
        return default_merge_keys
    return DEFAULT_MERGE_KEYS_BY_METRIC.get(metric_key, default_merge_keys)


def _merge_delta_table(
    spark: SparkSession,
    df: DataFrame,
    full_table_name: str,
    merge_keys: List[str],
) -> None:
    """Merges incoming DataFrame into an existing Delta table using merge_keys."""
    if not merge_keys:
        raise ValueError("merge_keys must contain at least one column name for merging.")

    target_df = spark.table(full_table_name)
    missing_cols = [k for k in merge_keys if k not in target_df.columns or k not in df.columns]
    if missing_cols:
        raise KeyError(f"Merge keys missing from source or target table '{full_table_name}': {missing_cols}")

    target_alias = "target"
    source_alias = "source"
    join_predicate = " AND ".join(
        f"{target_alias}.`{k}` = {source_alias}.`{k}`" for k in merge_keys
    )

    delta_table = DeltaTable.forName(spark, full_table_name)
    (
        delta_table.alias(target_alias)
        .merge(df.alias(source_alias), join_predicate)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def upsert_monitor_metrics(
    catalog: str,
    schema: str,
    data_summary: Optional[DataFrame] = None,
    per_column: Optional[DataFrame] = None,
    per_error_type: Optional[DataFrame] = None,
    schema_monitor_summary: Optional[DataFrame] = None,
    schema_monitor_details: Optional[DataFrame] = None,
    mapping_dict: Optional[Dict[str, DataFrame]] = None,
    merge_keys: Optional[List[str]] = None,
    project_root: Optional[str] = None,
) -> Dict[str, str]:
    """Writes or merges monitor metric DataFrames into <catalog>.<schema>.<table>
    and records missing metric table locations once in pipe_project.json.
    """
    if not catalog or not schema:
        raise ValueError("Both 'catalog' and 'schema' must be provided.")

    effective_merge_keys = list(merge_keys) if merge_keys is not None else ["batch_id", "table"]
    metrics_to_process: Dict[str, DataFrame] = {}

    if mapping_dict is not None:
        if not isinstance(mapping_dict, dict):
            raise TypeError(f"'mapping_dict' must be a dict or None, got {type(mapping_dict).__name__}.")

        seen_normalized_keys: Dict[str, str] = {}
        for raw_key, df_val in mapping_dict.items():
            normalized_key = str(raw_key).strip().lower()
            if normalized_key in seen_normalized_keys:
                raise ValueError(
                    f"Duplicate metric key '{raw_key}' (conflicts with '{seen_normalized_keys[normalized_key]}') in mapping_dict."
                )
            seen_normalized_keys[normalized_key] = str(raw_key)

            if normalized_key not in METRIC_KEYS:
                raise KeyError(
                    f"Unsupported metric key '{raw_key}' in mapping_dict. Allowed keys: {METRIC_KEYS}"
                )
            if df_val is not None:
                if not isinstance(df_val, DataFrame):
                    raise TypeError(f"Metric '{raw_key}' must be a DataFrame, got {type(df_val).__name__}.")
                metrics_to_process[normalized_key] = df_val

    explicit_args = {
        "data_summary": data_summary,
        "per_column": per_column,
        "per_error_type": per_error_type,
        "schema_monitor_summary": schema_monitor_summary,
        "schema_monitor_details": schema_monitor_details,
    }

    for key, df_val in explicit_args.items():
        if df_val is not None:
            if not isinstance(df_val, DataFrame):
                raise TypeError(f"Parameter '{key}' must be a DataFrame, got {type(df_val).__name__}.")
            metrics_to_process[key] = df_val

    if not metrics_to_process:
        raise ValueError("At least one metric DataFrame must be provided via parameters or 'mapping_dict'.")

    resolved_root = find_project_root(project_root)
    project_json_path = os.path.join(resolved_root, "pipe_project.json")
    project_data = _load_pipe_project(project_json_path)
    monitor_metrics_cfg: Dict[str, Optional[str]] = project_data["project"]["monitor_metrics"]  # type: ignore[index]
    project_updated = False

    spark: Optional[SparkSession] = None
    processed_tables: Dict[str, str] = {}

    for metric_key, metric_df in metrics_to_process.items():
        if spark is None:
            spark = metric_df.sparkSession

        full_table_name = f"{catalog}.{schema}.{metric_key}"

        if not monitor_metrics_cfg.get(metric_key):
            monitor_metrics_cfg[metric_key] = full_table_name
            project_updated = True

        metric_merge_keys = _resolve_merge_keys(metric_key, effective_merge_keys)

        if spark.catalog.tableExists(full_table_name):
            _merge_delta_table(spark, metric_df, full_table_name, metric_merge_keys)
        else:
            metric_df.write.format("delta").mode("overwrite").saveAsTable(full_table_name)

        processed_tables[metric_key] = full_table_name

    if project_updated:
        _save_pipe_project_atomic(project_json_path, project_data)

    return processed_tables