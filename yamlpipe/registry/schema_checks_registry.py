from typing import Any, Dict, List, Optional, Set, Tuple
from pyspark.sql import DataFrame
from pyspark.sql.functions import expr

from yamlpipe.utility.enums import DataTypeAlias


class SchemaQualityRegistry:
    """
    Registry for schema-level data quality validation.
    Generates PySpark expressions to build a nested `schema_monitor` Struct column
    evaluating metadata lazily with zero Spark driver actions.
    """

    COMPLEX_BASE_TYPES = {"struct", "array", "map"}

    @staticmethod
    def _normalize_base_type(raw_type: str) -> str:
        normalized = DataTypeAlias.normalize(str(raw_type)).strip().lower()
        base = normalized.split("<", 1)[0].strip()
        if base in ("array", "list"):
            return "array"
        if base in ("struct", "row"):
            return "struct"
        if base in ("map", "dict"):
            return "map"
        return base

    @classmethod
    def _collect_schema_fields(
        cls,
        schema_json: Optional[List[Dict[str, Any]]],
        prefix: str = "",
    ) -> Tuple[List[str], Dict[str, str], Set[str]]:
        required_cols: List[str] = []
        expected_types: Dict[str, str] = {}
        all_paths: Set[str] = set()

        if not schema_json:
            return required_cols, expected_types, all_paths

        for entry in schema_json:
            name = entry.get("name")
            if not name:
                continue

            full_name = f"{prefix}.{name}" if prefix else name
            all_paths.add(full_name)

            if entry.get("required", False):
                required_cols.append(full_name)

            raw_type = entry.get("data_type")
            base_type = cls._normalize_base_type(raw_type) if raw_type else ""
            if base_type:
                expected_types[full_name] = base_type

            children = entry.get("contains") or []
            if not isinstance(children, list) or not children:
                continue

            if base_type == "struct":
                child_req, child_types, child_paths = cls._collect_schema_fields(
                    children, prefix=full_name
                )
                required_cols.extend(child_req)
                expected_types.update(child_types)
                all_paths.update(child_paths)
            elif base_type == "array":
                # Array element type check (do not add to required_cols / drift missing)
                elem_cfg = children[0] if isinstance(children[0], dict) else {}
                elem_raw_type = elem_cfg.get("data_type")
                if elem_raw_type:
                    expected_types[f"{full_name}[]"] = cls._normalize_base_type(elem_raw_type)
                if cls._normalize_base_type(elem_raw_type or "") == "struct":
                    elem_children = elem_cfg.get("contains") or []
                    _, child_types, _ = cls._collect_schema_fields(
                        elem_children, prefix=f"{full_name}[]"
                    )
                    expected_types.update(child_types)

        return required_cols, expected_types, all_paths

    @classmethod
    def _collect_df_paths(cls, df: DataFrame) -> Tuple[Set[str], Dict[str, str]]:
        """Extracts DataFrame paths and normalized base types (struct/array/map/scalar)."""
        paths: Set[str] = set()
        dtypes_map: Dict[str, str] = {}

        def _walk(fields, prefix: str = "") -> None:
            for field in fields:
                if field.name == "schema_monitor":
                    continue
                full_name = f"{prefix}.{field.name}" if prefix else field.name
                paths.add(full_name)

                dtype_name = field.dataType.typeName().lower()
                dtypes_map[full_name] = cls._normalize_base_type(dtype_name)

                if dtype_name == "struct":
                    _walk(field.dataType.fields, full_name)
                elif dtype_name == "array":
                    elem = field.dataType.elementType
                    elem_type_name = elem.typeName().lower()
                    dtypes_map[f"{full_name}[]"] = cls._normalize_base_type(elem_type_name)
                    if elem_type_name == "struct":
                        _walk(elem.fields, f"{full_name}[]")

        _walk(df.schema.fields)
        return paths, dtypes_map

    @classmethod
    def router(
        cls,
        df: DataFrame,
        check: dict,
        schema_json: Optional[List[Dict[str, Any]]] = None,
    ) -> Tuple[str, str, str]:
        if not isinstance(check, dict):
            raise TypeError(f"[SchemaQualityRegistry] Check rule must be a dict, got '{type(check).__name__}'.")

        check_type = check.get("check_type", check.get("type", "N/A")).lower()
        severity = check.get("severity", "warn").lower()

        handlers = {
            "required_missing": cls._handle_required_missing,
            "required_columns": cls._handle_required_missing,
            "req_columns": cls._handle_required_missing,
            "type_mismatch": cls._handle_type_mismatch,
            "data_types": cls._handle_type_mismatch,
            "data_type": cls._handle_type_mismatch,
            "no_duplicate_columns": cls._handle_no_duplicate_columns,
            "no_duplicate": cls._handle_no_duplicate_columns,
            "no_duplicated_columns": cls._handle_no_duplicate_columns,
            "forbidden_exist": cls._handle_forbidden_exist,
            "forbidden_exists": cls._handle_forbidden_exist,
        }

        handler = handlers.get(check_type)
        if not handler:
            raise ValueError(f"[SchemaQualityRegistry] Unsupported check_type: '{check_type}'.")

        if check_type in ("required_missing", "required_columns", "req_columns"):
            std_key = "required_missing"
        elif check_type in ("type_mismatch", "data_types", "data_type"):
            std_key = "type_mismatch"
        elif check_type in ("no_duplicate_columns", "no_duplicate", "no_duplicated_columns"):
            std_key = "no_duplicate_columns"
        else:
            std_key = "forbidden_exist"

        return std_key, handler(df=df, check=check, schema_json=schema_json), severity

    @classmethod
    def apply_schema_checks(
        cls,
        df: DataFrame,
        schema_checks: List[dict],
        schema_json: Optional[List[Dict[str, Any]]] = None,
        drift_info: Optional[Dict[str, List[str]]] = None,
    ) -> DataFrame:
        checks_list = list(schema_checks or [])
        struct_fields: Dict[str, str] = {}

        explicit_forbidden_checks = [
            c for c in checks_list
            if str(c.get("check_type", c.get("type", ""))).lower() in ("forbidden_exist", "forbidden_exists")
        ]

        mandatory_checks: List[Dict[str, Any]] = [
            {"check_type": "required_missing"},
            {"check_type": "no_duplicate_columns"},
            {"check_type": "type_mismatch"},
        ]

        for chk in checks_list:
            ctype = str(chk.get("check_type", chk.get("type", ""))).lower()
            if ctype in ("required_missing", "required_columns", "req_columns"):
                mandatory_checks[0] = chk
            elif ctype in ("no_duplicate_columns", "no_duplicate", "no_duplicated_columns"):
                mandatory_checks[1] = chk
            elif ctype in ("type_mismatch", "data_types", "data_type"):
                mandatory_checks[2] = chk

        for check in mandatory_checks + explicit_forbidden_checks:
            try:
                key, field_expr, _ = cls.router(df, check, schema_json=schema_json)
                struct_fields[key] = field_expr
            except Exception as e:
                raise RuntimeError(f"Schema compilation failed for rule: {check}") from e

        default_fields = {
            "required_missing": "CAST(ARRAY() AS ARRAY<STRING>)",
            "type_mismatch": "CAST(ARRAY() AS ARRAY<STRUCT<column:STRING, expected_type:STRING, actual_type:STRING>>)",
            "no_duplicate_columns": "STRUCT(true AS condition, CAST(ARRAY() AS ARRAY<STRING>) AS columns)",
            "forbidden_exist": "CAST(ARRAY() AS ARRAY<STRING>)",
        }

        for key, default_expr in default_fields.items():
            struct_fields.setdefault(key, default_expr)

        added_cols = (drift_info or {}).get("added_columns") or []
        removed_cols = (drift_info or {}).get("removed_columns") or []

        added_expr = (
            "ARRAY(" + ", ".join(f"'{c}'" for c in added_cols) + ")"
            if added_cols
            else "CAST(ARRAY() AS ARRAY<STRING>)"
        )
        removed_expr = (
            "ARRAY(" + ", ".join(f"'{c}'" for c in removed_cols) + ")"
            if removed_cols
            else "CAST(ARRAY() AS ARRAY<STRING>)"
        )

        status_expr = (
            f"CASE WHEN SIZE({struct_fields['required_missing']}) = 0 "
            f"AND SIZE({struct_fields['type_mismatch']}) = 0 "
            f"AND {struct_fields['no_duplicate_columns']}.condition = true "
            f"AND SIZE({struct_fields['forbidden_exist']}) = 0 "
            f"THEN 'PASSED' ELSE 'FAILED' END"
        )

        full_struct_expr = (
            f"NAMED_STRUCT("
            f"'status', {status_expr}, "
            f"'required_missing', {struct_fields['required_missing']}, "
            f"'type_mismatch', {struct_fields['type_mismatch']}, "
            f"'no_duplicate_columns', {struct_fields['no_duplicate_columns']}, "
            f"'forbidden_exist', {struct_fields['forbidden_exist']}, "
            f"'added_columns', {added_expr}, "
            f"'removed_columns', {removed_expr}"
            f")"
        )

        return df.withColumn("schema_monitor", expr(full_struct_expr))

    @classmethod
    def _handle_required_missing(
        cls,
        df: DataFrame,
        check: dict,
        schema_json: Optional[List[Dict[str, Any]]] = None,
    ) -> str:
        schema_req, _, _ = cls._collect_schema_fields(schema_json)
        explicit_cols = check.get("columns")
        required_cols = explicit_cols if (isinstance(explicit_cols, list) and explicit_cols) else schema_req

        if not required_cols:
            return "CAST(ARRAY() AS ARRAY<STRING>)"

        df_paths, _ = cls._collect_df_paths(df)
        missing_cols = [c for c in required_cols if c not in df_paths and c not in df.columns]

        if not missing_cols:
            return "CAST(ARRAY() AS ARRAY<STRING>)"

        formatted_cols = [f"'{c}'" for c in missing_cols]
        return f"ARRAY({','.join(formatted_cols)})"

    @classmethod
    def _handle_type_mismatch(
        cls,
        df: DataFrame,
        check: dict,
        schema_json: Optional[List[Dict[str, Any]]] = None,
    ) -> str:
        _, schema_types, _ = cls._collect_schema_fields(schema_json)
        explicit_cols = check.get("columns")
        if isinstance(explicit_cols, dict) and explicit_cols:
            expected_types = {k: cls._normalize_base_type(v) for k, v in explicit_cols.items()}
        else:
            expected_types = schema_types

        if not expected_types:
            return "CAST(ARRAY() AS ARRAY<STRUCT<column:STRING, expected_type:STRING, actual_type:STRING>>)"

        _, current_dtypes = cls._collect_df_paths(df)
        mismatch_structs = []

        for col_name, expected_type_norm in expected_types.items():
            # العمود المفقود لا يُسجّل كـ TYPE_MISMATCH
            if col_name not in current_dtypes:
                continue

            actual_type_norm = current_dtypes[col_name]
            if actual_type_norm != expected_type_norm:
                mismatch_structs.append(
                    f"NAMED_STRUCT('column', '{col_name}', "
                    f"'expected_type', '{expected_type_norm}', "
                    f"'actual_type', '{actual_type_norm}')"
                )

        if not mismatch_structs:
            return "CAST(ARRAY() AS ARRAY<STRUCT<column:STRING, expected_type:STRING, actual_type:STRING>>)"

        return f"ARRAY({','.join(mismatch_structs)})"

    @classmethod
    def _handle_no_duplicate_columns(
        cls,
        df: DataFrame,
        check: dict,
        schema_json: Optional[List[Dict[str, Any]]] = None,
    ) -> str:
        raw_cols = [c for c in df.columns if c != "schema_monitor"]
        seen = set()
        duplicates = set()

        for c in raw_cols:
            c_lower = c.lower()
            if c_lower in seen:
                duplicates.add(c)
            else:
                seen.add(c_lower)

        if not duplicates:
            return "STRUCT(true AS condition, CAST(ARRAY() AS ARRAY<STRING>) AS columns)"

        formatted_dups = [f"'{c}'" for c in sorted(duplicates)]
        return f"STRUCT(false AS condition, ARRAY({','.join(formatted_dups)}) AS columns)"

    @classmethod
    def _handle_forbidden_exist(
        cls,
        df: DataFrame,
        check: dict,
        schema_json: Optional[List[Dict[str, Any]]] = None,
    ) -> str:
        forbidden_cols = check.get("columns", [])
        if not forbidden_cols:
            return "CAST(ARRAY() AS ARRAY<STRING>)"

        df_paths, _ = cls._collect_df_paths(df)
        found_forbidden = [c for c in forbidden_cols if c in df_paths or c in df.columns]

        if not found_forbidden:
            return "CAST(ARRAY() AS ARRAY<STRING>)"

        formatted_forbidden = [f"'{c}'" for c in found_forbidden]
        return f"ARRAY({','.join(formatted_forbidden)})"