from datetime import datetime
from typing import List, Dict, Any, Optional, Set
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class MonitorManager:

    FLAG_TYPE_TO_ERROR_TYPE: Dict[str, str] = {
        "duplicate": "DUPLICATE",
        "duplication": "DUPLICATE",
        "is_duplicate": "DUPLICATE",
        "duplicate_error": "DUPLICATE",
        "duplication_error": "DUPLICATE",
        "lookup": "LOOKUP",
        "is_lookup": "LOOKUP",
        "lookup_error": "LOOKUP",
        "foreign_key": "FOREIGN_KEY",
        "foriegn_key": "FOREIGN_KEY",
        "is_foreign_key": "FOREIGN_KEY",
        "foreign_key_error": "FOREIGN_KEY",
        "foriegn_key_error": "FOREIGN_KEY",
    }

    @classmethod
    def _resolve_flag_error_type(cls, flag_dict: Dict[str, Any]) -> str:
        """Resolves error_type using explicit flag_type first, avoiding output_column collisions."""
        explicit_type = (
            flag_dict.get("flag_type")
            or flag_dict.get("check_type")
            or flag_dict.get("type")
        )
        if explicit_type is not None and str(explicit_type).strip():
            norm = str(explicit_type).strip().lower()
            return cls.FLAG_TYPE_TO_ERROR_TYPE.get(norm, str(explicit_type).strip().upper())

        if flag_dict.get("error_type") is not None and str(flag_dict.get("error_type")).strip():
            raw_err = str(flag_dict["error_type"]).strip()
            return cls.FLAG_TYPE_TO_ERROR_TYPE.get(raw_err.lower(), raw_err.upper())

        flag_name = str(flag_dict.get("flag_name") or "").strip()
        return cls.FLAG_TYPE_TO_ERROR_TYPE.get(flag_name.lower(), flag_name.upper())

    @staticmethod
    def build_rules_regex_pattern(error_suffixes: Optional[Set[str]] = None) -> str:
        """
        Generates a regex pattern strictly based on provided error suffixes.
        Sorts longer suffixes first so sub-strings aren't prematurely matched.
        """
        if not error_suffixes:
            return r"^(.*?)_([A-Z0-9_]+_ERROR)$"

        sorted_suffixes = sorted(list(error_suffixes), key=len, reverse=True)
        suffix_or_pattern = "|".join(sorted_suffixes)

        return f"^(.*?)_({suffix_or_pattern})$"

    @classmethod
    def generate_metrics(
        cls,
        df: DataFrame,
        table_name: str,
        flags: List[dict],
        check_summary: Dict[str, bool],
        batch_id=None,
        error_suffixes: Optional[Set[str]] = None
    ) -> Dict[str, DataFrame]:
        try:
            batch_id_val = batch_id if batch_id else None
            created_at_val = datetime.now()
            creation_date_val = created_at_val.date()
            results: Dict[str, DataFrame] = {}

            schema_checks = check_summary.get("schema_checks_exist", False)
            column_checks = check_summary.get("columns_checks_exist", False)
            table_checks = check_summary.get("table_checks_exist", False)

            requires_data_scan = column_checks or table_checks or cls._has_active_flags(flags)

            if schema_checks and "schema_monitor" in df.columns:
                results["schema_summary"] = cls._build_schema_summary(
                    df, table_name, batch_id_val, created_at_val, creation_date_val
                )
                results["schema_monitor_details"] = cls._build_schema_details_metrics(
                    df, table_name, batch_id_val, created_at_val, creation_date_val
                )

            if not requires_data_scan:
                return results

            data_summary_df = cls._build_data_monitor_summary(
                df, table_name, flags, batch_id_val, created_at_val, creation_date_val
            )
            results["data_monitor_summary"] = data_summary_df

            exploded_errors = None
            exploded_warnings = None

            rules_regex_pattern = cls.build_rules_regex_pattern(error_suffixes)

            if column_checks:
                exploded_errors, exploded_warnings = cls._prepare_exploded_issue_streams(df)

                results["per_column_metrics"] = cls._build_per_column_metrics(
                    table_name,
                    data_summary_df,
                    exploded_errors,
                    exploded_warnings,
                    rules_regex_pattern,
                    batch_id_val,
                    created_at_val,
                    creation_date_val
                )

            if table_checks or column_checks or cls._has_non_freshness_flags(flags):
                results["per_error_type_metrics"] = cls._build_by_error_type_metrics(
                    df,
                    table_name,
                    flags,
                    data_summary_df,
                    exploded_errors,
                    exploded_warnings,
                    rules_regex_pattern,
                    batch_id_val,
                    created_at_val,
                    creation_date_val
                )

            return results

        except Exception as e:
            raise RuntimeError(f"Error generating monitoring metrics: {str(e)}") from e

    @staticmethod
    def _has_active_flags(flags: List[dict]) -> bool:
        return len(flags) > 0

    @staticmethod
    def _has_non_freshness_flags(flags: List[dict]) -> bool:
        return any(not f.get("is_freshness", False) for f in flags)

    @staticmethod
    def _build_schema_summary(
        df: DataFrame,
        table_name: str,
        batch_id_val=None,
        created_at_val: Optional[datetime] = None,
        creation_date_val=None
    ) -> DataFrame:
        ts_val = created_at_val or datetime.now()
        dt_val = creation_date_val or ts_val.date()

        data_cols_count = len([c for c in df.columns if c != "schema_monitor"])
        has_added = "added_columns" in [f.name for f in df.schema["schema_monitor"].dataType.fields]
        has_removed = "removed_columns" in [f.name for f in df.schema["schema_monitor"].dataType.fields]

        added_expr = (
            F.size(F.col("schema_monitor.added_columns"))
            if has_added else F.lit(0)
        )
        removed_expr = (
            F.size(F.col("schema_monitor.removed_columns"))
            if has_removed else F.lit(0)
        )

        return (
            df.limit(1)
            .select(
                F.lit(batch_id_val).alias("batch_id"),
                F.lit(table_name).alias("table"),
                F.lit(data_cols_count).cast("int").alias("number_of_columns"),
                F.col("schema_monitor.status").alias("schema_status"),
                F.size(F.col("schema_monitor.required_missing")).alias("required_missing_count"),
                F.size(F.col("schema_monitor.type_mismatch")).alias("type_mismatch_count"),
                F.size(F.col("schema_monitor.no_duplicate_columns.columns")).alias("duplicate_columns_count"),
                F.size(F.col("schema_monitor.forbidden_exist")).alias("forbidden_exist_count"),
                added_expr.alias("added_columns_count"),
                removed_expr.alias("removed_columns_count"),
                F.lit(ts_val).cast("timestamp").alias("created_at"),
                F.lit(dt_val).cast("date").alias("creation_date"),
            )
        )

    @staticmethod
    def _build_schema_details_metrics(
        df: DataFrame,
        table_name: str,
        batch_id_val=None,
        created_at_val: Optional[datetime] = None,
        creation_date_val=None
    ) -> DataFrame:
        ts_val = created_at_val or datetime.now()
        dt_val = creation_date_val or ts_val.date()

        monitor_fields = {f.name for f in df.schema["schema_monitor"].dataType.fields}

        req_missing_df = df.limit(1).select(
            F.explode_outer(F.col("schema_monitor.required_missing")).alias("col_name")
        ).select(
            F.lit(batch_id_val).alias("batch_id"),
            F.lit(table_name).alias("table"),
            F.lit("REQUIRED_MISSING").alias("issue_type"),
            F.col("col_name").alias("column_name"),
            F.lit(None).cast("string").alias("expected_type"),
            F.lit(None).cast("string").alias("actual_type"),
            F.lit(ts_val).cast("timestamp").alias("created_at"),
            F.lit(dt_val).cast("date").alias("creation_date"),
        ).filter(F.col("column_name").isNotNull())

        mismatched_df = df.limit(1).select(
            F.explode_outer(F.col("schema_monitor.type_mismatch")).alias("mismatched")
        ).select(
            F.lit(batch_id_val).alias("batch_id"),
            F.lit(table_name).alias("table"),
            F.lit("TYPE_MISMATCH").alias("issue_type"),
            F.col("mismatched.column").alias("column_name"),
            F.col("mismatched.expected_type").alias("expected_type"),
            F.col("mismatched.actual_type").alias("actual_type"),
            F.lit(ts_val).cast("timestamp").alias("created_at"),
            F.lit(dt_val).cast("date").alias("creation_date"),
        ).filter(F.col("column_name").isNotNull())

        duplicates_df = df.limit(1).select(
            F.explode_outer(F.col("schema_monitor.no_duplicate_columns.columns")).alias("col_name")
        ).select(
            F.lit(batch_id_val).alias("batch_id"),
            F.lit(table_name).alias("table"),
            F.lit("DUPLICATE_COLUMN").alias("issue_type"),
            F.col("col_name").alias("column_name"),
            F.lit(None).cast("string").alias("expected_type"),
            F.lit(None).cast("string").alias("actual_type"),
            F.lit(ts_val).cast("timestamp").alias("created_at"),
            F.lit(dt_val).cast("date").alias("creation_date"),
        ).filter(F.col("column_name").isNotNull())

        forbidden_df = df.limit(1).select(
            F.explode_outer(F.col("schema_monitor.forbidden_exist")).alias("col_name")
        ).select(
            F.lit(batch_id_val).alias("batch_id"),
            F.lit(table_name).alias("table"),
            F.lit("FORBIDDEN_EXIST").alias("issue_type"),
            F.col("col_name").alias("column_name"),
            F.lit(None).cast("string").alias("expected_type"),
            F.lit(None).cast("string").alias("actual_type"),
            F.lit(ts_val).cast("timestamp").alias("created_at"),
            F.lit(dt_val).cast("date").alias("creation_date"),
        ).filter(F.col("column_name").isNotNull())

        added_expr = (
            F.explode_outer(F.col("schema_monitor.added_columns"))
            if "added_columns" in monitor_fields
            else F.lit(None).cast("string")
        )
        added_df = df.limit(1).select(added_expr.alias("col_name")).select(
            F.lit(batch_id_val).alias("batch_id"),
            F.lit(table_name).alias("table"),
            F.lit("ADDED_COLUMN").alias("issue_type"),
            F.col("col_name").alias("column_name"),
            F.lit(None).cast("string").alias("expected_type"),
            F.lit(None).cast("string").alias("actual_type"),
            F.lit(ts_val).cast("timestamp").alias("created_at"),
            F.lit(dt_val).cast("date").alias("creation_date"),
        ).filter(F.col("column_name").isNotNull())

        removed_expr = (
            F.explode_outer(F.col("schema_monitor.removed_columns"))
            if "removed_columns" in monitor_fields
            else F.lit(None).cast("string")
        )
        removed_df = df.limit(1).select(removed_expr.alias("col_name")).select(
            F.lit(batch_id_val).alias("batch_id"),
            F.lit(table_name).alias("table"),
            F.lit("REMOVED_COLUMN").alias("issue_type"),
            F.col("col_name").alias("column_name"),
            F.lit(None).cast("string").alias("expected_type"),
            F.lit(None).cast("string").alias("actual_type"),
            F.lit(ts_val).cast("timestamp").alias("created_at"),
            F.lit(dt_val).cast("date").alias("creation_date"),
        ).filter(F.col("column_name").isNotNull())

        return (
            req_missing_df
            .union(mismatched_df)
            .union(duplicates_df)
            .union(forbidden_df)
            .union(added_df)
            .union(removed_df)
        )
    
    @classmethod
    def _build_data_monitor_summary(
        cls,
        df: DataFrame,
        table_name: str,
        flags: List[dict],
        batch_id_val=None,
        created_at_val: Optional[datetime] = None,
        creation_date_val=None
    ) -> DataFrame:
        ts_val = created_at_val or datetime.now()
        dt_val = creation_date_val or ts_val.date()

        freshness_flag = next((f for f in flags if f.get("is_freshness", False)), None)
        freshness_col_name = freshness_flag["flag_name"] if freshness_flag else None

        agg_exprs = [
            F.count("*").alias("total_rows"),
            F.sum(F.when(F.size(F.col("Errors")) > 0, 1).otherwise(0)).alias("rows_with_errors"),
            F.sum(F.when(F.size(F.col("Warnings")) > 0, 1).otherwise(0)).alias("rows_with_warnings"),
        ]

        if freshness_col_name and freshness_col_name in df.columns:
            agg_exprs.append(F.max(F.col(freshness_col_name)).alias("freshness_lag"))
        else:
            agg_exprs.append(F.lit(None).cast("double").alias("freshness_lag"))

        summary_df = df.agg(*agg_exprs)

        invalid_conditions = [F.size(F.col("Errors")) > 0]
        for f in flags:
            if not f.get("on_split_keep", False) and not f.get("is_freshness", False):
                flag_name = f["flag_name"]
                invalid_conditions.append(F.coalesce(F.col(flag_name), F.lit(0)) != 0)

        invalid_expr = invalid_conditions[0]
        for cond in invalid_conditions[1:]:
            invalid_expr = invalid_expr | cond

        invalid_rows_df = df.filter(invalid_expr).agg(F.count("*").alias("_invalid_rows_tmp"))

        denom_expr = F.when(F.col("total_rows") == 0, 1).otherwise(F.col("total_rows"))

        return (
            summary_df.crossJoin(invalid_rows_df)
            .withColumn("valid_rows", F.col("total_rows") - F.col("_invalid_rows_tmp"))
            .withColumn("valid_rate", F.round((F.col("valid_rows") / denom_expr) * 100, 2))
            .withColumn("error_rate", F.round((F.col("rows_with_errors") / denom_expr) * 100, 2))
            .withColumn("warn_rate", F.round((F.col("rows_with_warnings") / denom_expr) * 100, 2))
            .select(
                F.lit(batch_id_val).alias("batch_id"),
                F.lit(table_name).alias("table"),
                F.col("total_rows"),
                F.col("valid_rows"),
                F.col("valid_rate"),
                F.col("rows_with_errors"),
                F.col("rows_with_warnings"),
                F.col("error_rate"),
                F.col("warn_rate"),
                F.col("freshness_lag"),
                F.lit(ts_val).cast("timestamp").alias("created_at"),
                F.lit(dt_val).cast("date").alias("creation_date")
            )
        )

    @staticmethod
    def _prepare_exploded_issue_streams(df: DataFrame):
        filtered_errors = df.filter(F.coalesce(F.size(F.col("Errors")), F.lit(0)) > 0)
        filtered_warnings = df.filter(F.coalesce(F.size(F.col("Warnings")), F.lit(0)) > 0)

        exploded_errors = filtered_errors.select(
            F.explode(F.col("Errors")).alias("raw_rule"),
            F.lit("error").alias("severity")
        )
        exploded_warnings = filtered_warnings.select(
            F.explode(F.col("Warnings")).alias("raw_rule"),
            F.lit("warn").alias("severity")
        )
        return exploded_errors, exploded_warnings

    @classmethod
    def _build_per_column_metrics(
        cls,
        table_name: str,
        data_summary_df: DataFrame,
        exploded_errors: Optional[DataFrame],
        exploded_warnings: Optional[DataFrame],
        rules_regex_pattern: str,
        batch_id_val=None,
        created_at_val: Optional[datetime] = None,
        creation_date_val=None
    ) -> DataFrame:
        ts_val = created_at_val or datetime.now()
        dt_val = creation_date_val or ts_val.date()

        streams = []
        if exploded_errors is not None:
            streams.append(exploded_errors)
        if exploded_warnings is not None:
            streams.append(exploded_warnings)

        if not streams:
            empty_schema = (
                "batch_id string, table string, column string, error_type string, "
                "severity string, error_count long, error_rate double, "
                "created_at timestamp, creation_date date"
            )
            return data_summary_df.sparkSession.createDataFrame([], empty_schema)

        combined_column_rules = streams[0]
        for s in streams[1:]:
            combined_column_rules = combined_column_rules.union(s)

        denom_df = data_summary_df.select(
            F.when(F.col("total_rows") == 0, 1).otherwise(F.col("total_rows")).alias("total_rows_denom")
        )

        return (
            combined_column_rules
            .withColumn("column", F.regexp_extract(F.col("raw_rule"), rules_regex_pattern, 1))
            .withColumn("rule_type", F.regexp_extract(F.col("raw_rule"), rules_regex_pattern, 2))
            .withColumn("column", F.when(F.col("column") == "", F.element_at(F.split(F.col("raw_rule"), "_"), 1)).otherwise(F.col("column")))
            .withColumn("rule_type", F.when(F.col("rule_type") == "", F.element_at(F.split(F.col("raw_rule"), "_"), -1)).otherwise(F.col("rule_type")))
            .groupBy("column", "rule_type", "severity")
            .agg(F.count("*").alias("error_count"))
            .crossJoin(denom_df)
            .withColumn("error_rate", F.round((F.col("error_count") / F.col("total_rows_denom")) * 100, 2))
            .select(
                F.lit(batch_id_val).alias("batch_id"),
                F.lit(table_name).alias("table"),
                F.col("column"),
                F.col("rule_type").alias("error_type"),
                F.col("severity"),
                F.col("error_count"),
                F.col("error_rate"),
                F.lit(ts_val).cast("timestamp").alias("created_at"),
                F.lit(dt_val).cast("date").alias("creation_date")
            )
        )

    @classmethod
    def _build_by_error_type_metrics(
        cls,
        df: DataFrame,
        table_name: str,
        flags: List[dict],
        data_summary_df: DataFrame,
        exploded_errors: Optional[DataFrame],
        exploded_warnings: Optional[DataFrame],
        rules_regex_pattern: str,
        batch_id_val=None,
        created_at_val: Optional[datetime] = None,
        creation_date_val=None
    ) -> DataFrame:
        ts_val = created_at_val or datetime.now()
        dt_val = creation_date_val or ts_val.date()

        streams = []

        if exploded_errors is not None:
            extracted_err = exploded_errors.withColumn(
                "extracted_type", F.regexp_extract(F.col("raw_rule"), rules_regex_pattern, 2)
            ).withColumn(
                "error_type",
                F.when(F.col("extracted_type") != "", F.col("extracted_type"))
                .otherwise(F.element_at(F.split(F.col("raw_rule"), "_"), -1))
            )

            streams.append(
                extracted_err.select(
                    F.col("error_type"),
                    F.lit("column").alias("check_level")
                )
            )

        if exploded_warnings is not None:
            extracted_warn = exploded_warnings.withColumn(
                "extracted_type", F.regexp_extract(F.col("raw_rule"), rules_regex_pattern, 2)
            ).withColumn(
                "error_type",
                F.when(F.col("extracted_type") != "", F.col("extracted_type"))
                .otherwise(F.element_at(F.split(F.col("raw_rule"), "_"), -1))
            )

            streams.append(
                extracted_warn.select(
                    F.col("error_type"),
                    F.lit("column").alias("check_level")
                )
            )

        for f in flags:
            if f.get("is_freshness", False):
                continue

            flag_name = f["flag_name"]
            flag_error_type = cls._resolve_flag_error_type(f)

            flag_df = df.filter(F.coalesce(F.col(flag_name), F.lit(0)) != 0).select(
                F.lit(flag_error_type).alias("error_type"),
                F.lit("table").alias("check_level")
            )
            streams.append(flag_df)

        if not streams:
            empty_schema = (
                "batch_id string, table string, error_type string, check_level string, "
                "number_of_violations long, error_rate double, "
                "created_at timestamp, creation_date date"
            )
            return df.sparkSession.createDataFrame([], empty_schema)

        all_issues_df = streams[0]
        for s in streams[1:]:
            all_issues_df = all_issues_df.union(s)

        denom_df = data_summary_df.select(
            F.when(F.col("total_rows") == 0, 1).otherwise(F.col("total_rows")).alias("total_rows_denom")
        )

        return (
            all_issues_df
            .groupBy("error_type", "check_level")
            .agg(F.count("*").alias("number_of_violations"))
            .crossJoin(denom_df)
            .withColumn(
                "error_rate",
                F.round((F.col("number_of_violations") / F.col("total_rows_denom")) * 100, 2)
            )
            .select(
                F.lit(batch_id_val).alias("batch_id"),
                F.lit(table_name).alias("table"),
                F.col("error_type"),
                F.col("check_level"),
                F.col("number_of_violations"),
                F.col("error_rate"),
                F.lit(ts_val).cast("timestamp").alias("created_at"),
                F.lit(dt_val).cast("date").alias("creation_date")
            )
        )