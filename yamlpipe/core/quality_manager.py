import re
from typing import Dict, Any, Tuple, Union, List, Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import expr, col, when, broadcast
from pyspark.storagelevel import StorageLevel

from yamlpipe.registry.schema_checks_registry import SchemaQualityRegistry
from yamlpipe.core.monitor_manager import MonitorManager
from yamlpipe.core.threshold_manager import ThresholdManager, ThresholdViolationError
from yamlpipe.utility.helper import Helper
from yamlpipe.utility.logger import get_logger

logger = get_logger("[ QualityManager ]")


class QualityManager:

    def __init__(self, parsed_config: Dict[str, Any], df: DataFrame):
        if not isinstance(parsed_config, dict):
            logger.error("[QualityManager Init Error] 'parsed_config' must be a dict.")
            raise TypeError(f"[QualityManager Init Error] 'parsed_config' must be a dictionary, got '{type(parsed_config).__name__}'.")

        if not isinstance(df, DataFrame):
            logger.error("[QualityManager Init Error] 'df' must be a valid PySpark DataFrame.")
            raise TypeError(f"[QualityManager Init Error] 'df' must be a valid PySpark DataFrame, got '{type(df).__name__}'.")

        self._parsed_config = parsed_config
        self._df = df

        raw_table_identifier = (
            parsed_config.get("table")
            or parsed_config.get("table_name")
            or "unknown_table"
        )
        self._table_name = Helper.parse_table_name(raw_table_identifier)
        logger.info(f"Initialized QualityManager for table: '{self._table_name}'")

        self._schema_checks = parsed_config.get("schema_checks", [])
        raw_col_checks = parsed_config.get("columns_checks")
        self._columns_checks = raw_col_checks if isinstance(raw_col_checks, dict) else {"error_expr": [], "warn_expr": []}
        self._registered_error_suffixes = parsed_config.get("registered_error_suffixes", [])
        self._table_checks = parsed_config.get("table_checks", {
            "need_join_checks": [],
            "checks": [],
            "temp_views_to_create": []
        })

        self._check_summary = {
            "schema_checks_exist": bool(self._schema_checks),
            "columns_checks_exist": bool(
                self._columns_checks.get("error_expr") or self._columns_checks.get("warn_expr")
            ),
            "table_checks_exist": bool(
                self._table_checks.get("checks") or self._table_checks.get("need_join_checks")
            ),
        }

        logger.debug(f"Check execution summary for '{self._table_name}': {self._check_summary}")

        self._flags: List[Dict[str, Any]] = []
        self._final_df: Optional[DataFrame] = None

    # =========================================================================
    # Entry Point (Static Method)
    # =========================================================================
    @staticmethod
    def apply_checks(
        parsed_config: Dict[str, Any],
        df: DataFrame,
        batch_id: Any = None,
        action: str = "keep",
        show_monitor_metrics: bool = False,
        persist_df: bool = True,
        storage_level: StorageLevel = StorageLevel.MEMORY_AND_DISK
    ) -> Union[Tuple[Any, ...], DataFrame]:
        """
        Static entry point to apply quality checks on a PySpark DataFrame using parsed configuration.
        Default action is 'keep' (no split).
        """
        qm = QualityManager(parsed_config=parsed_config, df=df)
        return qm._run_checks_pipeline(
            batch_id=batch_id,
            action=action,
            show_monitor_metrics=show_monitor_metrics,
            persist_df=persist_df,
            storage_level=storage_level
        )

    @staticmethod
    def apply_checks_and_apply_thresholds(
        parsed_config: Dict[str, Any],
        df: DataFrame,
        batch_id: Any = None,
        action: str = "split",
        show_monitor_metrics: bool = True,
        persist_df: bool = True,
        storage_level: StorageLevel = StorageLevel.MEMORY_AND_DISK,
        project_dir: Optional[str] = None,
        fail: str = "safe",
        output_form: str = "json",
        schema_level: Optional[bool] = None,
        threshold_batch_id: Any = None,
    ) -> Tuple[DataFrame, DataFrame, List[DataFrame], Union[Dict[str, Any], str]]:
        """
        Applies quality checks (splitting into valid_df & invalid_df plus metrics_dfs),
        then evaluates ThresholdManager.apply_thresholds and returns:
            (valid_df, invalid_df, metrics_dfs, threshold_result)
        """
        checks_output = QualityManager.apply_checks(
            parsed_config=parsed_config,
            df=df,
            batch_id=batch_id,
            action="split",
            show_monitor_metrics=True,
            persist_df=persist_df,
            storage_level=storage_level,
        )

        valid_df, invalid_df, *metric_dfs = checks_output
        metrics_list = list(metric_dfs)

        target_batch = threshold_batch_id if threshold_batch_id is not None else batch_id

        try:
            threshold_result = ThresholdManager.apply_thresholds(
                current_batch=target_batch,
                project_dir=project_dir,
                fail=fail,
                output_form=output_form,
                schema_level=schema_level,
            )
        except ThresholdViolationError as exc:
            exc.valid_df = valid_df
            exc.invalid_df = invalid_df
            exc.metrics_dfs = metrics_list
            raise

        return valid_df, invalid_df, metrics_list, threshold_result

    # =========================================================================
    # Internal Pipeline Execution
    # =========================================================================
    def _run_checks_pipeline(
        self,
        batch_id: Any = None,
        action: str = "keep",
        show_monitor_metrics: bool = False,
        persist_df: bool = True,
        storage_level: StorageLevel = StorageLevel.MEMORY_AND_DISK
    ) -> Union[Tuple[Any, ...], DataFrame]:
        logger.info(f"Applying quality checks on table '{self._table_name}' (batch_id: {batch_id}, action: {action})")

        current_df = self._df
        current_df = self._apply_schema_checks(current_df)
        current_df = self._apply_column_checks(current_df)
        current_df = self._apply_table_checks(current_df)

        self._final_df = current_df

        self._handle_persistence(persist_df, storage_level)
        data_outputs = self._route_data_outputs(action)

        if show_monitor_metrics:
            logger.info("Generating monitor metrics...")
            metrics_outputs = self._generate_and_parse_metrics(batch_id=batch_id)
            return data_outputs + tuple(metrics_outputs)

        return data_outputs[0] if len(data_outputs) == 1 else data_outputs

    # =========================================================================
    # Private Step 1: Schema Checks
    # =========================================================================
    def _apply_schema_checks(self, df: DataFrame) -> DataFrame:
        if not self._schema_checks:
            return df

        logger.info("Executing Schema-Level Quality Checks...")
        try:
            return SchemaQualityRegistry.apply_schema_checks(df, self._schema_checks)
        except Exception as e:
            logger.error(f"Schema Quality evaluation failed for '{self._table_name}': {str(e)}", exc_info=True)
            raise RuntimeError(f"Schema Quality evaluation failed: {str(e)}") from e

    # =========================================================================
    # Private Step 2: Column Checks
    # =========================================================================
    def _apply_column_checks(self, df: DataFrame) -> DataFrame:
        error_exprs = self._columns_checks.get("error_expr", [])
        warning_exprs = self._columns_checks.get("warn_expr", [])

        # Skip creating Errors / Warnings columns when no column checks are configured
        if not error_exprs and not warning_exprs:
            logger.debug("No column checks configured; skipping Errors and Warnings columns.")
            return df

        logger.info(
            f"Executing Column-Level Quality Checks... "
            f"(Errors: {len(error_exprs)}, Warnings: {len(warning_exprs)})"
        )

        try:
            empty_array_sql = "array_except(array(cast(null as string)), array(cast(null as string)))"
            errors_sql = f"array_compact(flatten(array({', '.join(error_exprs)})))" if error_exprs else empty_array_sql
            warnings_sql = f"array_compact(flatten(array({', '.join(warning_exprs)})))" if warning_exprs else empty_array_sql

            return (
                df.withColumn("Errors", expr(errors_sql))
                  .withColumn("Warnings", expr(warnings_sql))
            )
        except Exception as e:
            logger.error(f"Column Quality evaluation failed for '{self._table_name}': {str(e)}", exc_info=True)
            raise RuntimeError(f"Column Quality evaluation failed. Check SQL expressions. Error: {str(e)}") from e

    # =========================================================================
    # Private Step 3: Table Checks Sub-pipeline
    # =========================================================================
    def _apply_table_checks(self, df: DataFrame) -> DataFrame:
        need_join_checks = self._table_checks.get("need_join_checks", [])
        checks_list = self._table_checks.get("checks", [])
        temp_views = self._table_checks.get("temp_views_to_create", [])

        if not need_join_checks and not checks_list:
            return df

        logger.info(
            f"Executing Table-Level Quality Checks "
            f"({len(need_join_checks)} join checks, {len(checks_list)} standard checks)..."
        )
        spark = df.sparkSession

        # Sub-step 3a: Create temporary views
        self._create_temp_views(spark, temp_views)

        # Sub-step 3b: Dynamic Spark LEFT JOINs
        if need_join_checks:
            df = self._process_join_checks(spark, df, need_join_checks)

        # Sub-step 3c: SQL Expression checks
        if checks_list:
            df = self._process_standard_table_checks(spark, df, checks_list)

        return df

    def _create_temp_views(self, spark: Any, temp_views: List[Dict[str, Any]]) -> None:
        for view_meta in temp_views:
            view_name = view_meta.get("view_name")
            raw_ref_table = view_meta.get("table")
            path = view_meta.get("path")
            fmt = view_meta.get("format", "delta")
            filter_cond = view_meta.get("filter")
            select_cols = view_meta.get("select_cols")

            if not view_name:
                continue

            if raw_ref_table:
                cleaned_ref_table = Helper.parse_table_name(raw_ref_table)
                logger.info(f"Creating temporary view '{view_name}' from table '{cleaned_ref_table}'")
                ref_df = spark.read.table(cleaned_ref_table)
            elif path:
                logger.info(f"Creating temporary view '{view_name}' from path '{path}' ({fmt})")
                ref_df = spark.read.format(fmt).load(path)
            else:
                continue

            if select_cols:
                ref_df = ref_df.select(*select_cols)

            if filter_cond:
                ref_df = ref_df.filter(filter_cond)

            ref_df.createOrReplaceTempView(view_name)

    def _process_join_checks(self, spark: Any, df: DataFrame, need_join_checks: List[Dict[str, Any]]) -> DataFrame:
        logger.info(f"Processing {len(need_join_checks)} join check(s) via Spark API...")
        current_df = df

        for join_chk in need_join_checks:
            ref_view_name = join_chk["ref_view"]
            ref_df = spark.table(ref_view_name)

            select_cols = join_chk.get("select_cols")
            if select_cols:
                tgt_key = join_chk["target_key"]
                cols_to_select = list(select_cols)
                if tgt_key not in cols_to_select:
                    cols_to_select.append(tgt_key)
                ref_df = ref_df.select(*cols_to_select)

            filter_cond = join_chk.get("filter")
            if filter_cond:
                ref_df = ref_df.filter(filter_cond)

            if join_chk.get("broadcast", True):
                ref_df = broadcast(ref_df)

            src_key = join_chk["source_key"]
            tgt_key = join_chk["target_key"]
            output_col = join_chk["output_col"]

            join_condition = (current_df[src_key] == ref_df[tgt_key])

            current_df = current_df.join(ref_df, on=join_condition, how="left")

            valid_flag_expr = when(ref_df[tgt_key].isNull(), 1).otherwise(0)
            current_df = current_df.withColumn(output_col, valid_flag_expr)

            flag_type = (
                join_chk.get("flag_type")
                or join_chk.get("check_type")
                or join_chk.get("type")
            )

            self._flags.append({
                "flag_name": output_col,
                "flag_type": flag_type,
                "on_split_keep": join_chk.get("on_split_keep", False),
                "is_freshness": join_chk.get("is_freshness", False)
            })

        return current_df

    def _process_standard_table_checks(self, spark: Any, df: DataFrame, checks_list: List[Dict[str, Any]]) -> DataFrame:
        df.createOrReplaceTempView("tmp_src")
        table_expr_str = ", ".join([chk["expr"] for chk in checks_list if chk.get("expr")])
        self._register_table_flags_from_checks(checks_list)

        try:
            sql_query = f"SELECT tmp_src.*, {table_expr_str} FROM tmp_src".strip()
            logger.debug(f"Running Table Check SQL Query:\n{sql_query}")
            return spark.sql(sql_query)
        except Exception as e:
            logger.error(f"Table Quality evaluation failed for '{self._table_name}': {str(e)}", exc_info=True)
            raise RuntimeError(f"Table Quality evaluation failed: {str(e)}") from e

    # =========================================================================
    # Private Post-processing Helpers
    # =========================================================================
    def _handle_persistence(self, persist_df: bool, storage_level: StorageLevel) -> None:
        if persist_df and self._final_df is not None:
            try:
                if not self._final_df.is_cached:
                    logger.info(f"Persisting evaluated DataFrame using storage level: {storage_level}")
                    self._final_df.persist(storage_level)
            except Exception as e:
                logger.warning(f"Failed to persist DataFrame: {str(e)}")

    def _route_data_outputs(self, action: str) -> Tuple[DataFrame, ...]:
        normalized_action = (action or "keep").lower()
        if normalized_action == "keep":
            logger.info("Routing data action: KEEP (Returning full DataFrame without splitting)")
            return (self._final_df,)

        logger.info("Routing data action: SPLIT (Splitting into valid & invalid DataFrames)")
        valid_df, invalid_df = QualityManager._split_df_internal(
            df=self._final_df,
            flags=self._flags,
            table_name=self._table_name,
        )
        return (valid_df, invalid_df)

    def _generate_and_parse_metrics(self, batch_id: Any = None) -> List[DataFrame]:
        metrics_dict = MonitorManager.generate_metrics(
            df=self._final_df,
            table_name=self._table_name,
            flags=self._flags,
            check_summary=self._check_summary,
            error_suffixes=self._registered_error_suffixes,
            batch_id=batch_id
        )

        extracted_metrics = []

        if self._check_summary.get("schema_checks_exist", False):
            if "schema_summary" in metrics_dict:
                extracted_metrics.append(metrics_dict["schema_summary"])
            if "schema_monitor_details" in metrics_dict:
                extracted_metrics.append(metrics_dict["schema_monitor_details"])

        has_active_flags = len(self._flags) > 0
        requires_data_scan = (
            self._check_summary.get("columns_checks_exist", False)
            or self._check_summary.get("table_checks_exist", False)
            or has_active_flags
        )

        if requires_data_scan and "data_monitor_summary" in metrics_dict:
            extracted_metrics.append(metrics_dict["data_monitor_summary"])

        if self._check_summary.get("columns_checks_exist", False) and "per_column_metrics" in metrics_dict:
            extracted_metrics.append(metrics_dict["per_column_metrics"])

        has_error_type_scope = (
            self._check_summary.get("table_checks_exist", False)
            or self._check_summary.get("columns_checks_exist", False)
        )
        if has_error_type_scope and "per_error_type_metrics" in metrics_dict:
            extracted_metrics.append(metrics_dict["per_error_type_metrics"])

        logger.info(f"Extracted {len(extracted_metrics)} metrics DataFrames successfully.")
        return extracted_metrics

    def _register_table_flags_from_checks(self, checks_list: List[Dict[str, Any]]) -> None:
        for check in checks_list:
            expr_str = check.get("expr", "").strip()
            matches = re.findall(r"AS\s+[`]?([a-zA-Z0-9_]+)[`]?$", expr_str, re.IGNORECASE)

            if matches:
                flag_name = matches[-1]
                flag_type = (
                    check.get("flag_type")
                    or check.get("check_type")
                    or check.get("type")
                )
                self._flags.append({
                    "flag_name": flag_name,
                    "flag_type": flag_type,
                    "on_split_keep": check.get("on_split_keep", False),
                    "is_freshness": check.get("is_freshness", False)
                })
                logger.debug(f"Registered table flag: '{flag_name}' (type: '{flag_type}')")

    @staticmethod
    def _split_df_internal(df: DataFrame, flags: List[Dict[str, Any]], table_name: str = "") -> Tuple[DataFrame, DataFrame]:
        try:
            has_errors_col = "Errors" in df.columns
            valid_conditions: List[str] = ["size(Errors) == 0"] if has_errors_col else []
            invalid_conditions: List[str] = ["size(Errors) > 0"] if has_errors_col else []

            for flag_info in flags:
                if not flag_info.get("on_split_keep", False):
                    flag_name = flag_info["flag_name"]
                    valid_conditions.append(f"coalesce(`{flag_name}`, 0) == 0")
                    invalid_conditions.append(f"coalesce(`{flag_name}`, 0) != 0")

            if not valid_conditions:
                return df, df.limit(0)

            valid_expr = " AND ".join(valid_conditions)
            invalid_expr = " OR ".join(invalid_conditions)

            logger.debug(f"Valid Filter Expr: {valid_expr}")
            logger.debug(f"Invalid Filter Expr: {invalid_expr}")

            valid_df = df.filter(valid_expr)
            invalid_df = df.filter(invalid_expr)

            return valid_df, invalid_df

        except Exception as e:
            logger.error(f"DataFrame split operation failed for '{table_name}': {str(e)}", exc_info=True)
            raise RuntimeError(f"DataFrame split operation failed: {str(e)}") from e

    @staticmethod
    def split_df(df: DataFrame, flags: Optional[List[Dict[str, Any]]] = None) -> Tuple[DataFrame, DataFrame]:
        return QualityManager._split_df_internal(df, flags or [])

    @staticmethod
    def unpersist(df: DataFrame) -> None:
        try:
            if df is not None and df.is_cached:
                df.unpersist()
                logger.info("Unpersisted evaluated DataFrame")
        except Exception as e:
            logger.warning(f"Unpersist warning: {str(e)}")