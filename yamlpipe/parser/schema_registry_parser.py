import os
from typing import Any, Dict, List, Optional, Set
import yaml


class SchemaRegistryParser:

    @staticmethod
    def _load_external_schema_yaml(project_root: str, ref_name: str) -> Dict[str, Any]:
        base_dir = os.path.join(project_root, "yaml_configs", "schema_registry")
        for ext in (".yaml", ".yml"):
            candidate = os.path.join(base_dir, f"{ref_name}{ext}")
            if os.path.isfile(candidate):
                with open(candidate, "r", encoding="utf-8") as f:
                    return yaml.safe_load(f) or {}
        raise FileNotFoundError(
            f"[SchemaRegistryParser Error] Referenced schema file '{ref_name}.yaml/.yml' "
            f"not found in '{base_dir}'."
        )

    @classmethod
    def _resolve_field(
        cls,
        field_name: str,
        field_cfg: Dict[str, Any],
        project_root: str,
        local_refs: Dict[str, Any],
        external_refs: Set[str],
        visiting: Set[str],
    ) -> Dict[str, Any]:
        required = bool(field_cfg.get("required", False))
        data_type = str(field_cfg.get("data_type", "string")).strip().lower()

        entry: Dict[str, Any] = {
            "name": field_name,
            "required": required,
            "data_type": data_type,
        }

        contains = field_cfg.get("contains")
        if not isinstance(contains, dict):
            return entry

        ref_name = contains.get("ref")
        if ref_name:
            ref_key = str(ref_name).strip()
            if ref_key in visiting:
                raise ValueError(f"[SchemaRegistryParser Error] Circular schema ref detected: '{ref_key}'")

            visiting.add(ref_key)
            if ref_key in local_refs:
                ref_schema_dict = local_refs[ref_key]
                source_kind = "inline"
            else:
                ext_doc = cls._load_external_schema_yaml(project_root, ref_key)
                ref_schema_dict = ext_doc.get("schema") or {}
                external_refs.add(ref_key)
                source_kind = "external"

            resolved_children = [
                cls._resolve_field(
                    child_name,
                    child_cfg or {},
                    project_root=project_root,
                    local_refs=local_refs,
                    external_refs=external_refs,
                    visiting=visiting,
                )
                for child_name, child_cfg in ref_schema_dict.items()
            ]
            visiting.remove(ref_key)

            entry["ref"] = ref_key
            entry["ref_source"] = source_kind
            entry["contains"] = resolved_children
            return entry

        resolved_children = [
            cls._resolve_field(
                child_name,
                child_cfg or {},
                project_root=project_root,
                local_refs=local_refs,
                external_refs=external_refs,
                visiting=visiting,
            )
            for child_name, child_cfg in contains.items()
        ]
        entry["contains"] = resolved_children
        return entry

    @classmethod
    def _field_to_ddl(cls, field_entry: Dict[str, Any]) -> str:
        name = f"`{field_entry['name']}`"
        dtype = field_entry["data_type"]
        children = field_entry.get("contains") or []

        if dtype == "array" and children:
            elem_ddl = cls._field_to_ddl(children[0]).split(":", 1)[1].strip()
            return f"{name}: ARRAY<{elem_ddl}>"

        if dtype == "struct" and children:
            inner = ", ".join(cls._field_to_ddl(c) for c in children)
            return f"{name}: STRUCT<{inner}>"

        if children:
            inner = ", ".join(cls._field_to_ddl(c) for c in children)
            return f"{name}: STRUCT<{inner}>"

        return f"{name}: {dtype.upper()}"

    @classmethod
    def parse(
        cls,
        raw_config: Dict[str, Any],
        project_root: str,
        current_selector: Optional[str] = None,
    ) -> Dict[str, Any]:
        schema_dict = raw_config.get("schema") or {}
        reserved_keys = {"table", "schema_checks", "schema"}
        local_refs = {
            k: v for k, v in raw_config.items()
            if k not in reserved_keys and isinstance(v, dict)
        }

        external_refs: Set[str] = set()
        visiting: Set[str] = set()
        if current_selector:
            visiting.add(current_selector)

        schema_json = [
            cls._resolve_field(
                field_name,
                field_cfg or {},
                project_root=project_root,
                local_refs=local_refs,
                external_refs=external_refs,
                visiting=visiting,
            )
            for field_name, field_cfg in schema_dict.items()
        ]

        ddl_fields = ", ".join(cls._field_to_ddl(f) for f in schema_json)
        schema_struct_type = f"STRUCT<{ddl_fields}>"

        return {
            "table": raw_config.get("table", current_selector),
            "schema_checks": raw_config.get("schema_checks", []),
            "schema_struct_type": schema_struct_type,
            "schema_json": schema_json,
            "contain_schema_from": sorted(external_refs),
        }