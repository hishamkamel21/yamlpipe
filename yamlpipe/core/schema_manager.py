from typing import Any, Dict, List, Optional, Tuple, Union
from pyspark.sql import DataFrame
from pyspark.storagelevel import StorageLevel

from yamlpipe.getter import Getter
from yamlpipe.core.monitor_manager import MonitorManager
from yamlpipe.registry.schema_checks_registry import SchemaQualityRegistry
from yamlpipe.utility.helper import Helper
from yamlpipe.utility.logger import get_logger

logger = get_logger("[ SchemaManager ]")


class SchemaManager:

    def __init__(
        self,
        schema_config: Dict[str, Any],
        df: DataFrame,
        table_name: Optional[str] = None,
    ):
        if not isinstance(schema_config, dict):
            raise TypeError(
                f"[SchemaManager Init Error] 'schema_config' must be a dict, got '{type(schema_config).__name__}'."
            )
        if not isinstance(df, DataFrame):
            raise TypeError(
                f"[SchemaManager Init Error] 'df' must be a valid PySpark DataFrame, got '{type(df).__name__}'."
            )

        self._schema_config = schema_config
        self._df = df
        raw_table = table_name or schema_config.get("table") or "unknown_table"
        self._table_name = Helper.parse_table_name(raw_table)
        self._schema_json: List[Dict[str, Any]] = schema_config.get("schema_json") or []
        self._schema_checks: List[Dict[str, Any]] = schema_config.get("schema_checks") or []

    @staticmethod
    def detect_drift_and_apply_checks(
        selector: str,
        df: DataFrame,
        project_dir: Optional[str] = None,
        batch_id: Any = None,
        show_monitor_metrics: bool = False,
        persist_df: bool = False,
        storage_level: StorageLevel = StorageLevel.MEMORY_AND_DISK,
        table_name: Optional[str] = None,
    ) -> Union[DataFrame, Tuple[DataFrame, DataFrame, DataFrame]]:
        """
        Loads schema registry entry using `Getter.get_schema(..., returns='all')`,
        detects schema drift (added_columns & removed_columns) against `schema_json`,
        applies schema checks (always running required_missing, no_duplicate_columns,
        and type_mismatch; plus forbidden_exist only if mentioned in schema_checks),
        and optionally returns `(checked_df, schema_monitor_summary, schema_monitor_details)`.
        """
        schema_cfg = Getter.get_schema(
            selector=selector,
            project_dir=project_dir,
            returns="all",
        )
        if not isinstance(schema_cfg, dict):
            raise ValueError(f"[SchemaManager Error] Schema '{selector}' did not return a dict.")

        manager = SchemaManager(schema_config=schema_cfg, df=df, table_name=table_name)
        return manager._run(
            batch_id=batch_id,
            show_monitor_metrics=show_monitor_metrics,
            persist_df=persist_df,
            storage_level=storage_level,
        )

    def _detect_drift(self) -> Dict[str, List[str]]:
        _, _, expected_paths = SchemaQualityRegistry._collect_schema_fields(self._schema_json)
        actual_paths, _ = SchemaQualityRegistry._collect_df_paths(self._df)

        added_columns = sorted(actual_paths - expected_paths)
        removed_columns = sorted(expected_paths - actual_paths)

        return {
            "added_columns": added_columns,
            "removed_columns": removed_columns,
        }

    def _run(
        self,
        batch_id: Any = None,
        show_monitor_metrics: bool = False,
        persist_df: bool = False,
        storage_level: StorageLevel = StorageLevel.MEMORY_AND_DISK,
    ) -> Union[DataFrame, Tuple[DataFrame, DataFrame, DataFrame]]:
        drift_info = self._detect_drift()
        checked_df = SchemaQualityRegistry.apply_schema_checks(
            df=self._df,
            schema_checks=self._schema_checks,
            schema_json=self._schema_json,
            drift_info=drift_info,
        )

        if persist_df:
            try:
                if not checked_df.is_cached:
                    checked_df.persist(storage_level)
            except Exception as exc:
                logger.warning(f"Failed to persist DataFrame for '{self._table_name}': {exc}")

        if not show_monitor_metrics:
            return checked_df

        metrics = MonitorManager.generate_metrics(
            df=checked_df,
            table_name=self._table_name,
            flags=[],
            check_summary={
                "schema_checks_exist": True,
                "columns_checks_exist": False,
                "table_checks_exist": False,
            },
            batch_id=batch_id,
        )

        summary_df = metrics["schema_summary"]
        details_df = metrics["schema_monitor_details"]
        return checked_df, summary_df, details_df