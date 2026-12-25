import json
import os
from typing import Any, Dict, List, Optional, Set, Tuple
import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from yamlpipe.utility.message_templates import ThresholdMessageTemplates
from yamlpipe.utility.logger import get_logger, find_project_root

logger = get_logger("[ ThresholdManager ]")


class ThresholdViolationError(Exception):
    """Raised when threshold checks fail.
    Stops pipeline execution while exposing both `message` and `result` (payload).
    """

    def __init__(self, message: str, result: Dict[str, Any]):
        super().__init__(message)
        self.message = message
        self.result = result


class ThresholdManager:
    """Evaluates batch quality thresholds against configured monitor metric tables."""

    ERROR_TYPE_ALIASES: Dict[str, Set[str]] = {
        "duplicate": {"duplicate", "duplication", "is_duplicate", "duplicate_error", "duplication_error"},
        "foreign_key": {"foreign_key", "foriegn_key", "is_foreign_key", "foreign_key_error", "foriegn_key_error"},
        "lookup": {"lookup", "is_lookup", "lookup_error"},
    }

    SCHEMA_ISSUE_SPECS: List[Dict[str, Any]] = [
        {
            "key": "duplicate_columns",
            "summary_col": "duplicate_columns_count",
            "detail_type": "DUPLICATE_COLUMN",
            "bool_keys": ["no_duplicate_columns"],
            "count_keys": ["duplicate_columns_count_should_be_le", "duplicate_error_count_should_be_le"],
            "rate_keys": ["duplicate_columns_rate_should_be_le", "duplicate_error_rate_should_be_le"],
        },
        {
            "key": "required_missing",
            "summary_col": "required_missing_count",
            "detail_type": "REQUIRED_MISSING",
            "bool_keys": ["no_required_missing"],
            "count_keys": ["required_missing_count_should_be_le"],
            "rate_keys": ["required_missing_rate_should_be_le"],
        },
        {
            "key": "type_mismatch",
            "summary_col": "type_mismatch_count",
            "detail_type": "TYPE_MISMATCH",
            "bool_keys": ["no_type_mismatch"],
            "count_keys": ["type_mismatch_count_should_be_le"],
            "rate_keys": ["type_mismatch_rate_should_be_le"],
        },
        {
            "key": "forbidden_exist",
            "summary_col": "forbidden_exist_count",
            "detail_type": "FORBIDDEN_EXIST",
            "bool_keys": ["no_forbidden_exists", "no_forbidden_exist"],
            "count_keys": ["forbidden_exist_count_should_be_le", "forbidden_exists_count_should_be_le"],
            "rate_keys": ["forbidden_exist_rate_should_be_le", "forbidden_exists_rate_should_be_le"],
        },
    ]

    @staticmethod
    def _first_not_none(d: Dict[str, Any], keys: List[str]) -> Tuple[Optional[str], Any]:
        for k in keys:
            if k in d and d[k] is not None:
                return k, d[k]
        return None, None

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
        if "batch_id" not in df.columns:
            return None
        available_cols = [c for c in cols if c in df.columns]
        if not available_cols:
            return None
        return df.select(*available_cols).filter(F.col("batch_id") == F.lit(current_batch))

    @staticmethod
    def _format_message(result: Dict[str, Any]) -> str:
        status = result.get("status", "UNKNOWN")
        batch_id = result.get("batch_id")
        tables_checked = result.get("tables_checked", 0)
        violations: List[Dict[str, Any]] = result.get("violations") or []

        if status == "SKIPPED":
            return (
                f"⏭️ Threshold Check SKIPPED | Batch: {batch_id} | "
                f"No monitor metric tables configured."
            )

        if not violations:
            return (
                f"✅ Threshold Check PASSED | Batch: {batch_id} | "
                f"Tables Checked: {tables_checked} | Violations: 0"
            )

        lines = [
            f"❌ Threshold Check FAILED | Batch: {batch_id} | "
            f"Tables Checked: {tables_checked} | Violations: {len(violations)}"
        ]
        for v in violations:
            tbl = v.get("table", "unknown")
            rule = v.get("rule", "unknown_rule")
            actual = v.get("actual")
            expected = v.get("expected")
            detail = v.get("detail")
            line = f"  🚨 📦 {tbl} | ⚙️ {rule} | 📉 actual={actual} | 🎯 expected={expected}"
            if detail:
                line += f" | 📋 {detail}"
            lines.append(line)

        return "\n".join(lines)

    @classmethod
    def _evaluate_data_summary(
        cls,
        spark: SparkSession,
        table_fqn: Optional[str],
        current_batch: Any,
        rules: Dict[str, Any],
    ) -> Tuple[List[Dict[str, Any]], Set[str]]:
        violations: List[Dict[str, Any]] = []
        tables_seen: Set[str] = set()

        needed_cols = [
            "batch_id",
            "table",
            "total_rows",
            "valid_rows",
            "rows_with_errors",
            "error_rate",
            "valid_rate",
            "warn_rate",
            "freshness_lag",
        ]
        df = cls._batch_filtered_df(spark, table_fqn or "", current_batch, needed_cols)
        if df is None:
            return violations, tables_seen

        freshness_limit = rules.get("freshness_lag_should_be_le")
        if freshness_limit is None:
            freshness_limit = rules.get("freshness_should_be_le")

        has_err_rate = "error_rate" in df.columns and rules.get("error_rate_should_be_le") is not None
        has_valid_rate = "valid_rate" in df.columns and rules.get("valid_rate_should_be_ge") is not None
        has_warn_rate = "warn_rate" in df.columns and rules.get("warn_rate_should_be_le") is not None
        has_freshness = "freshness_lag" in df.columns and freshness_limit is not None

        has_valid_count_rule = rules.get("valid_count_should_be_ge") is not None
        has_valid_rows_col = "valid_rows" in df.columns
        has_fallback_valid_cols = "total_rows" in df.columns and "rows_with_errors" in df.columns
        has_valid_count = has_valid_count_rule and (has_valid_rows_col or has_fallback_valid_cols)

        agg_exprs = []
        if has_err_rate:
            agg_exprs.append(F.max("error_rate").alias("max_error_rate"))
        if has_valid_rate:
            agg_exprs.append(F.min("valid_rate").alias("min_valid_rate"))
        if has_warn_rate:
            agg_exprs.append(F.max("warn_rate").alias("max_warn_rate"))
        if has_freshness:
            agg_exprs.append(F.max("freshness_lag").alias("max_freshness_lag"))
        if has_valid_count:
            valid_count_col = (
                F.coalesce(F.col("valid_rows"), F.lit(0))
                if has_valid_rows_col
                else (F.coalesce(F.col("total_rows"), F.lit(0)) - F.coalesce(F.col("rows_with_errors"), F.lit(0)))
            )
            agg_exprs.append(F.min(valid_count_col).alias("min_valid_count"))

        if "table" not in df.columns:
            return violations, tables_seen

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
                limit_val = float(rules["error_rate_should_be_le"])
                actual_val = r["max_error_rate"]
                if actual_val is not None and float(actual_val) > limit_val:
                    violations.append({
                        "table": tbl,
                        "rule": "error_rate_should_be_le",
                        "actual": float(actual_val),
                        "expected": f"<= {limit_val}",
                    })

            if has_valid_rate:
                limit_val = float(rules["valid_rate_should_be_ge"])
                actual_val = r["min_valid_rate"]
                if actual_val is not None and float(actual_val) < limit_val:
                    violations.append({
                        "table": tbl,
                        "rule": "valid_rate_should_be_ge",
                        "actual": float(actual_val),
                        "expected": f">= {limit_val}",
                    })

            if has_valid_count:
                limit_val = float(rules["valid_count_should_be_ge"])
                actual_val = r["min_valid_count"]
                if actual_val is not None and float(actual_val) < limit_val:
                    violations.append({
                        "table": tbl,
                        "rule": "valid_count_should_be_ge",
                        "actual": float(actual_val),
                        "expected": f">= {limit_val}",
                    })

            if has_warn_rate:
                limit_val = float(rules["warn_rate_should_be_le"])
                actual_val = r["max_warn_rate"]
                if actual_val is not None and float(actual_val) > limit_val:
                    violations.append({
                        "table": tbl,
                        "rule": "warn_rate_should_be_le",
                        "actual": float(actual_val),
                        "expected": f"<= {limit_val}",
                    })

            if has_freshness:
                limit_val = float(freshness_limit)
                actual_val = r["max_freshness_lag"]
                rule_used = (
                    "freshness_lag_should_be_le"
                    if rules.get("freshness_lag_should_be_le") is not None
                    else "freshness_should_be_le"
                )
                if actual_val is not None and float(actual_val) > limit_val:
                    violations.append({
                        "table": tbl,
                        "rule": rule_used,
                        "actual": float(actual_val),
                        "expected": f"<= {limit_val}",
                    })

        return violations, tables_seen

    @classmethod
    def _evaluate_error_type_rules(
        cls,
        spark: SparkSession,
        per_error_type_fqn: Optional[str],
        current_batch: Any,
        rules: Dict[str, Any],
    ) -> Tuple[List[Dict[str, Any]], Set[str]]:
        violations: List[Dict[str, Any]] = []
        tables_seen: Set[str] = set()

        rule_specs = [
            (
                "duplicate",
                rules.get("duplicate_error_count_should_be_le"),
                "duplicate_error_count_should_be_le",
                rules.get("duplicate_error_rate_should_be_le"),
                "duplicate_error_rate_should_be_le",
            ),
            (
                "foreign_key",
                rules.get("foreign_key_error_count_should_be_le"),
                "foreign_key_error_count_should_be_le",
                rules.get("foreign_key_error_rate_should_be_le"),
                "foreign_key_error_rate_should_be_le",
            ),
            (
                "lookup",
                rules.get("lookup_error_count_should_be_le"),
                "lookup_error_count_should_be_le",
                rules.get("lookup_error_rate_should_be_le"),
                "lookup_error_rate_should_be_le",
            ),
        ]

        active_specs = [
            spec for spec in rule_specs
            if spec[1] is not None or spec[3] is not None
        ]
        if not active_specs or not per_error_type_fqn:
            return violations, tables_seen

        needed_cols = ["batch_id", "table", "error_type", "number_of_violations", "error_rate"]
        df = cls._batch_filtered_df(spark, per_error_type_fqn, current_batch, needed_cols)
        if df is None or "table" not in df.columns or "error_type" not in df.columns:
            return violations, tables_seen

        has_count_col = "number_of_violations" in df.columns
        has_rate_col = "error_rate" in df.columns

        for category, count_limit, count_rule_name, rate_limit, rate_rule_name in active_specs:
            aliases = sorted(cls.ERROR_TYPE_ALIASES[category])
            cat_df = df.filter(F.lower(F.trim(F.col("error_type"))).isin(aliases))

            agg_list = []
            if count_limit is not None and has_count_col:
                agg_list.append(F.sum(F.coalesce(F.col("number_of_violations"), F.lit(0))).alias("total_count"))
            if rate_limit is not None and has_rate_col:
                agg_list.append(F.max(F.coalesce(F.col("error_rate"), F.lit(0.0))).alias("max_rate"))

            if not agg_list:
                continue

            rows = cat_df.groupBy("table").agg(*agg_list).collect()
            for r in rows:
                tbl = str(r["table"])
                tables_seen.add(tbl)

                if count_limit is not None and has_count_col:
                    limit_num = float(count_limit)
                    actual_cnt = float(r["total_count"] or 0)
                    if actual_cnt > limit_num:
                        violations.append({
                            "table": tbl,
                            "rule": count_rule_name,
                            "actual": actual_cnt,
                            "expected": f"<= {limit_num}",
                            "detail": f"per_error_type ({category} per-table)",
                        })

                if rate_limit is not None and has_rate_col:
                    limit_rate = float(rate_limit)
                    actual_rate = float(r["max_rate"] or 0.0)
                    if actual_rate > limit_rate:
                        violations.append({
                            "table": tbl,
                            "rule": rate_rule_name,
                            "actual": actual_rate,
                            "expected": f"<= {limit_rate}",
                            "detail": f"per_error_type ({category} per-table)",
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
    ) -> Tuple[List[Dict[str, Any]], Set[str]]:
        violations: List[Dict[str, Any]] = []
        tables_seen: Set[str] = set()

        if not schema_rules:
            return violations, tables_seen

        active_specs: List[Tuple[Dict[str, Any], Optional[str], Any, Optional[str], Any, Optional[str], Any]] = []
        for spec in cls.SCHEMA_ISSUE_SPECS:
            b_key, b_val = cls._first_not_none(schema_rules, spec["bool_keys"])
            c_key, c_val = cls._first_not_none(schema_rules, spec["count_keys"])
            r_key, r_val = cls._first_not_none(schema_rules, spec["rate_keys"])
            if bool(b_val) or c_val is not None or r_val is not None:
                active_specs.append((spec, b_key, b_val, c_key, c_val, r_key, r_val))

        if not active_specs:
            return violations, tables_seen

        summary_cols = ["batch_id", "table"] + [s["summary_col"] for s in cls.SCHEMA_ISSUE_SPECS]
        df_sum = cls._batch_filtered_df(spark, schema_summary_fqn or "", current_batch, summary_cols)

        counts_by_table: Dict[str, Dict[str, float]] = {}
        totals_by_table: Dict[str, float] = {}

        if df_sum is not None and "table" in df_sum.columns:
            avail_summary_cols = [s["summary_col"] for s in cls.SCHEMA_ISSUE_SPECS if s["summary_col"] in df_sum.columns]
            if avail_summary_cols:
                agg_exprs = [
                    F.max(F.coalesce(F.col(col_name), F.lit(0))).alias(col_name)
                    for col_name in avail_summary_cols
                ]
                for r in df_sum.groupBy("table").agg(*agg_exprs).collect():
                    tbl = str(r["table"])
                    tables_seen.add(tbl)
                    tbl_counts = {col_name: float(r[col_name] or 0) for col_name in avail_summary_cols}
                    counts_by_table[tbl] = tbl_counts
                    totals_by_table[tbl] = sum(tbl_counts.values())

        if not counts_by_table:
            df_det = cls._batch_filtered_df(
                spark, schema_details_fqn or "", current_batch, ["batch_id", "table", "issue_type", "column_name"]
            )
            if df_det is not None and "table" in df_det.columns and "issue_type" in df_det.columns:
                rows = (
                    df_det.groupBy("table", "issue_type")
                    .agg(F.count("*").alias("cnt"))
                    .collect()
                )
                for r in rows:
                    tbl = str(r["table"])
                    tables_seen.add(tbl)
                    issue_type = str(r["issue_type"] or "").strip().upper()
                    spec = next((s for s in cls.SCHEMA_ISSUE_SPECS if s["detail_type"] == issue_type), None)
                    if spec:
                        col_name = spec["summary_col"]
                        counts_by_table.setdefault(tbl, {})
                        counts_by_table[tbl][col_name] = counts_by_table[tbl].get(col_name, 0.0) + float(r["cnt"] or 0)
                        totals_by_table[tbl] = totals_by_table.get(tbl, 0.0) + float(r["cnt"] or 0)

        for tbl, tbl_counts in counts_by_table.items():
            denom = totals_by_table.get(tbl, 0.0)
            for spec, b_key, b_val, c_key, c_val, r_key, r_val in active_specs:
                actual_cnt = float(tbl_counts.get(spec["summary_col"], 0.0))
                actual_rate = round((actual_cnt / denom) * 100, 2) if denom > 0 else 0.0

                if bool(b_val) and actual_cnt > 0:
                    violations.append({
                        "table": tbl,
                        "rule": f"schema_level.{b_key}",
                        "actual": actual_cnt,
                        "expected": 0,
                        "detail": f"schema_monitor ({spec['key']})",
                    })

                if c_val is not None:
                    limit_cnt = float(c_val)
                    if actual_cnt > limit_cnt:
                        violations.append({
                            "table": tbl,
                            "rule": f"schema_level.{c_key}",
                            "actual": actual_cnt,
                            "expected": f"<= {limit_cnt}",
                            "detail": f"schema_monitor ({spec['key']})",
                        })

                if r_val is not None:
                    limit_rate = float(r_val)
                    if actual_rate > limit_rate:
                        violations.append({
                            "table": tbl,
                            "rule": f"schema_level.{r_key}",
                            "actual": actual_rate,
                            "expected": f"<= {limit_rate}",
                            "detail": f"schema_monitor ({spec['key']})",
                        })

        return violations, tables_seen

    @classmethod
    def apply_thresholds(
        cls,
        current_batch,
        project_dir: Optional[str] = None,
        schema_level: Optional[bool] = None,
    ) -> str:
        """Loads thresholds.yml and pipe_project.json, evaluates thresholds for current_batch,
        and returns the formatted message string.

        `schema_level` routing:
        - `True`  -> apply only `schema_level` thresholds
        - `False` -> apply only `columns_and_table_level` thresholds
        - `None`  -> apply all (`columns_and_table_level` and `schema_level`)

        Raises ThresholdViolationError carrying both message and result if any threshold fails.
        """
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
            msg = cls._format_message(result)
            logger.info(msg)
            return msg

        spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

        table_rules: Dict[str, Any] = thresholds_cfg.get("columns_and_table_level") or {}
        schema_rules: Dict[str, Any] = thresholds_cfg.get("schema_level") or {}

        run_table_level = schema_level is not True      # False -> True, None -> True, True -> False
        run_schema_level = schema_level is not False    # True -> True, None -> True, False -> False

        all_violations: List[Dict[str, Any]] = []
        tables_checked: Set[str] = set()

        if run_table_level:
            v_summary, t_summary = cls._evaluate_data_summary(
                spark, monitor_metrics.get("data_summary"), current_batch, table_rules
            )
            all_violations.extend(v_summary)
            tables_checked.update(t_summary)

            v_err_types, t_err_types = cls._evaluate_error_type_rules(
                spark, monitor_metrics.get("per_error_type"), current_batch, table_rules
            )
            all_violations.extend(v_err_types)
            tables_checked.update(t_err_types)

        if run_schema_level:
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

        formatted_message = (
            ThresholdMessageTemplates.render(result)
            if hasattr(ThresholdMessageTemplates, "render")
            else cls._format_message(result)
        )

        if not passed:
            logger.error(formatted_message)
            raise ThresholdViolationError(formatted_message, result)

        logger.info(formatted_message)
        return formatted_message