import json
import os
from typing import Any, Dict, List, Optional, Tuple, Union
import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from yamlpipe.utility.message_templates import ThresholdMessageTemplates
from yamlpipe.utility.logger import get_logger, find_project_root

logger = get_logger("[ ThresholdManager ]")


class ThresholdViolationError(Exception):
    """Raised in strict mode when one or more thresholds fail.
    Carries both the formatted message and the structured result dict.
    """

    def __init__(self, message: str, result: Dict[str, Any]):
        super().__init__(message)
        self.message = message
        self.result = result


class ThresholdManager:
    """Evaluates batch quality thresholds against configured monitor metric tables."""

    @staticmethod
    def _load_json(path: str) -> Dict[str, Any]:
        if not os.path.isfile(path):
            raise FileNotFoundError(f"[ThresholdManager Error] File not found: '{path}'")
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f) or {}

    @staticmethod
    def _load_yaml(path: str) -> Dict[str, Any]:
        if not os.path.isfile(path):
            raise FileNotFoundError(f"[ThresholdManager Error] File not found: '{path}'")
        with open(path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f) or {}

    @staticmethod
    def _batch_filtered_df(
        spark: SparkSession,
        table_fqn: str,
        current_batch: Any,
        cols: List[str],
    ) -> Optional[DataFrame]:
        if not table_fqn or not spark.catalog.tableExists(table_fqn):
            return None
        df = spark.table(table_fqn)
        available_cols = [c for c in cols if c in df.columns]
        if "batch_id" not in df.columns or not available_cols:
            return None
        return df.select(*available_cols).filter(F.col("batch_id") == F.lit(current_batch))

    @classmethod
    def _evaluate_data_summary(
        cls,
        spark: SparkSession,
        table_fqn: Optional[str],
        current_batch: Any,
        rules: Dict[str, Any],
    ) -> Tuple[List[Dict[str, Any]], set]:
        violations: List[Dict[str, Any]] = []
        tables_seen = set()

        needed_cols = ["batch_id", "table", "error_rate", "valid_rate", "warn_rate", "freshness_lag"]
        df = cls._batch_filtered_df(spark, table_fqn or "", current_batch, needed_cols)
        if df is None:
            return violations, tables_seen

        agg_exprs = []
        has_err_rate = "error_rate" in df.columns and rules.get("error_rate_should_be_less_than") is not None
        has_valid_rate = "valid_rate" in df.columns and rules.get("valid_rate_should_be_greater_than") is not None
        has_warn_rate = "warn_rate" in df.columns and rules.get("warn_rate_should_be_less_than") is not None
        has_freshness = "freshness_lag" in df.columns and rules.get("freshness_lag_should_be_less_than") is not None

        if has_err_rate:
            agg_exprs.append(F.max("error_rate").alias("max_error_rate"))
        if has_valid_rate:
            agg_exprs.append(F.min("valid_rate").alias("min_valid_rate"))
        if has_warn_rate:
            agg_exprs.append(F.max("warn_rate").alias("max_warn_rate"))
        if has_freshness:
            agg_exprs.append(F.max("freshness_lag").alias("max_freshness_lag"))

        if not agg_exprs:
            for row in df.select("table").distinct().collect():
                if row["table"] is not None:
                    tables_seen.add(str(row["table"]))
            return violations, tables_seen

        rows = df.groupBy("table").agg(*agg_exprs).collect()
        for r in rows:
            tbl = str(r["table"])
            tables_seen.add(tbl)

            if has_err_rate:
                limit_val = float(rules["error_rate_should_be_less_than"])
                actual_val = r["max_error_rate"]
                if actual_val is not None and float(actual_val) >= limit_val:
                    violations.append({
                        "table": tbl,
                        "rule": "error_rate_should_be_less_than",
                        "actual": float(actual_val),
                        "expected": f"< {limit_val}",
                    })

            if has_valid_rate:
                limit_val = float(rules["valid_rate_should_be_greater_than"])
                actual_val = r["min_valid_rate"]
                if actual_val is not None and float(actual_val) <= limit_val:
                    violations.append({
                        "table": tbl,
                        "rule": "valid_rate_should_be_greater_than",
                        "actual": float(actual_val),
                        "expected": f"> {limit_val}",
                    })

            if has_warn_rate:
                limit_val = float(rules["warn_rate_should_be_less_than"])
                actual_val = r["max_warn_rate"]
                if actual_val is not None and float(actual_val) >= limit_val:
                    violations.append({
                        "table": tbl,
                        "rule": "warn_rate_should_be_less_than",
                        "actual": float(actual_val),
                        "expected": f"< {limit_val}",
                    })

            if has_freshness:
                limit_val = float(rules["freshness_lag_should_be_less_than"])
                actual_val = r["max_freshness_lag"]
                if actual_val is not None and float(actual_val) >= limit_val:
                    violations.append({
                        "table": tbl,
                        "rule": "freshness_lag_should_be_less_than",
                        "actual": float(actual_val),
                        "expected": f"< {limit_val}",
                    })

        return violations, tables_seen

    @classmethod
    def _evaluate_duplicate_per_table(
        cls,
        spark: SparkSession,
        per_error_type_fqn: Optional[str],
        current_batch: Any,
        rules: Dict[str, Any],
    ) -> Tuple[List[Dict[str, Any]], set]:
        """Evaluates duplicate_error_count_should_be_less_than per table from per_error_type."""
        violations: List[Dict[str, Any]] = []
        tables_seen = set()

        dup_limit = rules.get("duplicate_error_count_should_be_less_than")
        if dup_limit is None or not per_error_type_fqn:
            return violations, tables_seen

        needed_cols = ["batch_id", "table", "error_type", "number_of_violations"]
        df = cls._batch_filtered_df(spark, per_error_type_fqn, current_batch, needed_cols)
        if df is None:
            return violations, tables_seen

        dup_df = df.filter(
            F.lower(F.col("error_type")).isin("duplication", "duplicate", "duplicate_error", "duplication_error")
        )

        per_table_rows = (
            dup_df.groupBy("table")
            .agg(F.sum(F.coalesce(F.col("number_of_violations"), F.lit(0))).alias("dup_count"))
            .collect()
        )

        threshold_num = float(dup_limit)
        for r in per_table_rows:
            tbl = str(r["table"])
            tables_seen.add(tbl)
            actual_dup = float(r["dup_count"] or 0)
            if actual_dup >= threshold_num:
                violations.append({
                    "table": tbl,
                    "rule": "duplicate_error_count_should_be_less_than",
                    "actual": actual_dup,
                    "expected": f"< {threshold_num}",
                    "detail": "per_error_type (per-table)",
                })

        return violations, tables_seen

    @classmethod
    def _evaluate_schema_level(
        cls,
        spark: SparkSession,
        schema_summary_fqn: Optional[str],
        schema_details_fqn: Optional[str],
        current_batch: Any,
        schema_rules: Dict[str, Any],
    ) -> Tuple[List[Dict[str, Any]], set]:
        violations: List[Dict[str, Any]] = []
        tables_seen = set()

        if not schema_rules.get("no_duplicate_columns"):
            return violations, tables_seen

        df_sum = cls._batch_filtered_df(
            spark, schema_summary_fqn or "", current_batch, ["batch_id", "table", "duplicate_columns_count"]
        )
        if df_sum is not None and "duplicate_columns_count" in df_sum.columns:
            rows = (
                df_sum.groupBy("table")
                .agg(F.max(F.coalesce(F.col("duplicate_columns_count"), F.lit(0))).alias("dup_cols"))
                .collect()
            )
            for r in rows:
                tbl = str(r["table"])
                tables_seen.add(tbl)
                if int(r["dup_cols"] or 0) > 0:
                    violations.append({
                        "table": tbl,
                        "rule": "schema_level.no_duplicate_columns",
                        "actual": int(r["dup_cols"]),
                        "expected": 0,
                    })
            return violations, tables_seen

        df_det = cls._batch_filtered_df(
            spark, schema_details_fqn or "", current_batch, ["batch_id", "table", "issue_type", "column_name"]
        )
        if df_det is not None and "issue_type" in df_det.columns:
            rows = (
                df_det.filter(F.col("issue_type") == F.lit("DUPLICATE_COLUMN"))
                .groupBy("table")
                .agg(F.count("*").alias("dup_cols"))
                .collect()
            )
            for r in rows:
                tbl = str(r["table"])
                tables_seen.add(tbl)
                if int(r["dup_cols"] or 0) > 0:
                    violations.append({
                        "table": tbl,
                        "rule": "schema_level.no_duplicate_columns",
                        "actual": int(r["dup_cols"]),
                        "expected": 0,
                    })

        return violations, tables_seen

    @classmethod
    def apply_thresholds(
        cls,
        current_batch,
        project_dir: Optional[str] = None,
        fail: str = "safe",
        output_form: str = "json",
        schema_level: bool = False,
    ) -> Union[Dict[str, Any], str]:
        """Loads thresholds.yml and pipe_project.json, evaluates thresholds for current_batch,
        and returns either a dict ('json') or rendered string ('message').
        In 'strict' mode on violation, raises ThresholdViolationError (which carries both message and result).
        """
        fail_mode = (fail or "safe").lower()
        out_mode = (output_form or "json").lower()

        if fail_mode not in ("strict", "safe"):
            raise ValueError(f"[ThresholdManager Error] 'fail' must be 'strict' or 'safe', got '{fail}'.")
        if out_mode not in ("json", "message"):
            raise ValueError(f"[ThresholdManager Error] 'output_form' must be 'json' or 'message', got '{output_form}'.")

        proj_root = find_project_root(project_dir)
        project_cfg = cls._load_json(os.path.join(proj_root, "pipe_project.json"))
        thresholds_cfg = cls._load_yaml(os.path.join(proj_root, "thresholds.yml"))

        monitor_metrics: Dict[str, Optional[str]] = (
            project_cfg.get("project", {}).get("monitor_metrics", {})
        )

        active_tables = [t for t in monitor_metrics.values() if t]
        if not active_tables:
            result = {
                "batch_id": current_batch,
                "status": "SKIPPED",
                "passed": True,
                "tables_checked": 0,
                "violations": [],
            }
            return ThresholdMessageTemplates.render(result) if out_mode == "message" else result

        spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

        table_rules: Dict[str, Any] = thresholds_cfg.get("columns_and_table_level") or {}
        schema_rules: Dict[str, Any] = thresholds_cfg.get("schema_level") or {}

        all_violations: List[Dict[str, Any]] = []
        tables_checked = set()

        v_summary, t_summary = cls._evaluate_data_summary(
            spark, monitor_metrics.get("data_summary"), current_batch, table_rules
        )
        all_violations.extend(v_summary)
        tables_checked.update(t_summary)

        v_dup, t_dup = cls._evaluate_duplicate_per_table(
            spark, monitor_metrics.get("per_error_type"), current_batch, table_rules
        )
        all_violations.extend(v_dup)
        tables_checked.update(t_dup)

        if schema_level:
            v_schema, t_schema = cls._evaluate_schema_level(
                spark,
                monitor_metrics.get("schema_monitor_summary"),
                monitor_metrics.get("schema_monitor_details"),
                current_batch,
                schema_rules,
            )
            all_violations.extend(v_schema)
            tables_checked.update(t_schema)

        passed = len(all_violations) == 0
        result: Dict[str, Any] = {
            "batch_id": current_batch,
            "status": "PASSED" if passed else "FAILED",
            "passed": passed,
            "tables_checked": len(tables_checked),
            "violations": all_violations,
        }

        formatted_message = ThresholdMessageTemplates.render(result)

        if not passed and fail_mode == "strict":
            logger.error(formatted_message)
            raise ThresholdViolationError(formatted_message, result)

        if not passed:
            logger.warning(formatted_message)
        else:
            logger.info(formatted_message)

        return formatted_message if out_mode == "message" else result