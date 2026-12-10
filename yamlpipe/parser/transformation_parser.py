import logging
from typing import Dict, Any, List, Set, Optional
from yamlpipe.yamlpipe.registry.transformation_registry import TransformationRegistry
from yamlpipe.yamlpipe.utility.logger import get_logger

logger = get_logger("TransformationParser")


class TransformationParser:

    @classmethod
    def parse(
        cls,
        raw_config: Dict[str, Any],
        file_map: Optional[Dict[str, Dict[str, Any]]] = None,
        schemas: Optional[Dict[str, List[str]]] = None,
        visited_refs: Optional[Set[str]] = None,
    ) -> Dict[str, Any]:
        """
        Parses transformation configurations. Top-level 'rules' list can contain expressions,
        function calls, or inline 'join' / 'joins' definitions.
        """
        if not isinstance(raw_config, dict):
            raise TypeError(
                f"[TransformationParser Error] Expected dict configuration, got {type(raw_config).__name__}"
            )

        file_map = file_map or {}
        visited_refs = visited_refs or set()

        # Resolve DAG / modular references
        resolved_config = cls._resolve_references(raw_config, file_map, visited_refs)
        clean_config = cls._sanitize_dict(resolved_config)

        raw_table = clean_config.get("table", "unknown_table")
        main_alias = clean_config.get("alias", "c")

        parsed_stages: List[Dict[str, Any]] = []
        registered_aliases: List[str] = [main_alias]

        # Get top-level rules (or fallback to legacy stages format)
        raw_rules = clean_config.get("rules", [])
        if not raw_rules and "stages" in clean_config and isinstance(clean_config["stages"], list):
            # Flatten legacy stages into rules list
            raw_rules = []
            for stage in clean_config["stages"]:
                if isinstance(stage, dict):
                    if "joins" in stage:
                        raw_rules.append({"joins": stage["joins"]})
                    elif "rules" in stage:
                        raw_rules.extend(stage.get("rules", []))

        current_rules_buffer = []

        def flush_rules_buffer():
            nonlocal current_rules_buffer
            if current_rules_buffer:
                parsed_stages.append({"type": "rules", "data": current_rules_buffer})
                current_rules_buffer = []

        if isinstance(raw_rules, list):
            for item in raw_rules:
                if not isinstance(item, dict):
                    continue

                # Handle join / joins inside rules sequence
                if "join" in item or "joins" in item:
                    flush_rules_buffer()
                    raw_join_data = item.get("join") if "join" in item else item.get("joins")
                    
                    parsed_joins = []
                    if isinstance(raw_join_data, dict):
                        parsed_join = cls._parse_join(cls._sanitize_dict(raw_join_data))
                        parsed_joins.append(parsed_join)
                        if parsed_join.get("alias"):
                            registered_aliases.append(parsed_join["alias"])
                    elif isinstance(raw_join_data, list):
                        for join_item in raw_join_data:
                            if isinstance(join_item, dict):
                                parsed_join = cls._parse_join(cls._sanitize_dict(join_item))
                                parsed_joins.append(parsed_join)
                                if parsed_join.get("alias"):
                                    registered_aliases.append(parsed_join["alias"])

                    if parsed_joins:
                        parsed_stages.append({"type": "joins", "data": parsed_joins})

                # Handle standard transformation rules/expressions
                else:
                    sanitized_rule = cls._sanitize_dict(item)
                    expanded = TransformationRegistry.process_rule(sanitized_rule)
                    if expanded:
                        current_rules_buffer.extend(expanded)

            flush_rules_buffer()

        contained_functions = sorted(
            list(cls._extract_function_names(clean_config))
        )

        output = {
            "table": raw_table,
            "alias": main_alias,
            "registered_aliases": sorted(list(set(registered_aliases))),
            "stages": parsed_stages,
            "ContainVarsFrom": clean_config.get("ContainVarsFrom", []),
            "ContainFunctionsFrom": contained_functions,
        }

        if schemas is not None:
            output["schemas"] = schemas

        return output

    @classmethod
    def _resolve_references(
        cls,
        current_config: Dict[str, Any],
        file_map: Dict[str, Dict[str, Any]],
        visited_refs: Set[str]
    ) -> Dict[str, Any]:
        ref_key = current_config.get("run_ref")
        if not ref_key:
            return current_config

        if ref_key in visited_refs:
            raise ValueError(f"[TransformationParser Error] Circular dependency detected in 'run_ref': {ref_key}")

        if ref_key not in file_map:
            raise KeyError(f"[TransformationParser Error] Reference target '{ref_key}' not found in folder scope.")

        visited_refs.add(ref_key)
        target_raw = file_map[ref_key]

        parent_resolved = cls._resolve_references(target_raw, file_map, visited_refs)

        merged_config = {
            "table": current_config.get("table") or parent_resolved.get("table"),
            "alias": current_config.get("alias") or parent_resolved.get("alias"),
            "rules": []
        }

        parent_rules = parent_resolved.get("rules", parent_resolved.get("stages", []))
        current_rules = current_config.get("rules", current_config.get("stages", []))

        merged_config["rules"] = parent_rules + current_rules
        return merged_config

    @classmethod
    def _extract_function_names(cls, data: Any) -> Set[str]:
        found_funcs: Set[str] = set()
        if isinstance(data, dict):
            for k, v in data.items():
                if k in ("call_function", "call_func") and isinstance(v, str):
                    found_funcs.add(v.strip())
                else:
                    found_funcs.update(cls._extract_function_names(v))
        elif isinstance(data, list):
            for item in data:
                found_funcs.update(cls._extract_function_names(item))
        return found_funcs

    @classmethod
    def _sanitize_dict(cls, d: Dict[str, Any]) -> Dict[str, Any]:
        sanitized = {}
        for k, v in d.items():
            clean_k = str(k).replace("\xa0", "").strip()
            if isinstance(v, dict):
                sanitized[clean_k] = cls._sanitize_dict(v)
            elif isinstance(v, list):
                sanitized[clean_k] = [
                    cls._sanitize_dict(i) if isinstance(i, dict) else (i.replace("\xa0", "").strip() if isinstance(i, str) else i)
                    for i in v
                ]
            elif isinstance(v, str):
                sanitized[clean_k] = v.replace("\xa0", "").strip()
            else:
                sanitized[clean_k] = v
        return sanitized

    @classmethod
    def _parse_join(cls, join_cfg: Dict[str, Any]) -> Dict[str, Any]:
        target_table = join_cfg.get("table", "")
        tbl_alias = join_cfg.get("alias") or target_table
        how = str(join_cfg.get("how", join_cfg.get("type", "left"))).lower()
        broadcast = bool(join_cfg.get("broadcast", False))
        on_clause = join_cfg.get("on_clause") or join_cfg.get("on", "")
        filter_cond = join_cfg.get("filter")
        select_cols = join_cfg.get("select_cols") or join_cfg.get("select")
        sql_clause = (
            join_cfg.get("sql")
            or f"{how.upper()} JOIN {target_table} AS `{tbl_alias}` ON {on_clause}"
        )

        return {
            "table": target_table,
            "alias": tbl_alias,
            "how": how,
            "broadcast": broadcast,
            "on_clause": on_clause,
            "filter": filter_cond,
            "select_cols": select_cols,
            "sql": sql_clause,
        }