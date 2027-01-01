import hashlib
import json
import logging
import os
import threading
import uuid
from typing import Any, Dict, List, Union
from filelock import FileLock, Timeout
from yamlpipe.utility.logger import get_logger

logger = get_logger("[ CacheManager ]")


class ReentrantFileLock:
    """Process-safe and Thread-safe Re-entrant File Lock keyed by file path."""
    _thread_local = threading.local()

    def __init__(self, lock_file_path: str, timeout: int = 30):
        self.lock_file_path = lock_file_path
        self.timeout = timeout
        self.lock = FileLock(lock_file_path, timeout=timeout)

    def __enter__(self):
        if not hasattr(self._thread_local, "locks"):
            self._thread_local.locks = {}

        if self.lock_file_path in self._thread_local.locks:
            self._thread_local.locks[self.lock_file_path] += 1
            return self

        self.lock.acquire(timeout=self.timeout)
        self._thread_local.locks[self.lock_file_path] = 1
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.lock_file_path in self._thread_local.locks:
            self._thread_local.locks[self.lock_file_path] -= 1
            if self._thread_local.locks[self.lock_file_path] == 0:
                del self._thread_local.locks[self.lock_file_path]
                self.lock.release()


class CacheManager:

    @staticmethod
    def _compute_md5(file_path: str) -> str:
        """Calculates MD5 hash of a single file to detect content changes."""
        hasher = hashlib.md5()
        try:
            with open(file_path, "rb") as f:
                while chunk := f.read(8192):
                    hasher.update(chunk)
            md5_hash = hasher.hexdigest()
            logger.debug(f"Computed MD5 for '{file_path}': {md5_hash}")
            return md5_hash
        except FileNotFoundError:
            err_msg = f"[CacheManager Error] File missing for hashing: '{file_path}'"
            logger.error(err_msg)
            raise FileNotFoundError(err_msg)

    @classmethod
    def _get_target_hashes(cls, target_path: str) -> Union[str, Dict[str, str]]:
        if os.path.isfile(target_path):
            logger.debug(f"Target is a single file: '{target_path}'")
            return cls._compute_md5(target_path)

        if os.path.isdir(target_path):
            logger.debug(f"Target is a folder: '{target_path}'. Computing hashes for contained YAML files...")
            folder_hashes: Dict[str, str] = {}
            yaml_files = [
                f for f in sorted(os.listdir(target_path))
                if f.endswith((".yaml", ".yml"))
            ]
            if not yaml_files:
                err_msg = f"[CacheManager Error] No YAML configurations found in folder: '{target_path}'"
                logger.error(err_msg)
                raise FileNotFoundError(err_msg)

            for fname in yaml_files:
                file_stem = fname.rsplit(".", 1)[0]
                full_path = os.path.join(target_path, fname)
                folder_hashes[file_stem] = cls._compute_md5(full_path)

            logger.debug(f"Computed folder hashes for '{target_path}': {len(folder_hashes)} file(s) hashed.")
            return folder_hashes

        err_msg = f"[CacheManager Error] Target path does not exist: '{target_path}'"
        logger.error(err_msg)
        raise FileNotFoundError(err_msg)

    @staticmethod
    def _resolve_yaml_target(project_root: str, subfolder: str, selector: str) -> str:
        """Resolves a YAML file or folder path under root (pipeline/vars) or yaml_configs/."""
        if subfolder in ("pipeline", "vars"):
            base_dir = os.path.join(project_root, subfolder)
        else:
            base_dir = os.path.join(project_root, "yaml_configs", subfolder)

        direct_path = os.path.join(base_dir, selector)
        if os.path.isdir(direct_path) or os.path.isfile(direct_path):
            return direct_path

        for ext in (".yaml", ".yml"):
            candidate = os.path.join(base_dir, f"{selector}{ext}")
            if os.path.isfile(candidate):
                return candidate

        err_msg = f"[CacheManager Error] Target '{selector}' not found in '{base_dir}'"
        logger.error(err_msg)
        raise FileNotFoundError(err_msg)

    @staticmethod
    def _resolve_function_path(project_root: str, func_name: str) -> str:
        func_path = os.path.join(project_root, "functions", f"{func_name}.py")
        if os.path.exists(func_path):
            return func_path
        err_msg = f"[CacheManager Error] Function file missing: '{func_path}'"
        logger.error(err_msg)
        raise FileNotFoundError(err_msg)

    @staticmethod
    def _resolve_custom_check_path(project_root: str, check_name: str) -> str:
        check_path = os.path.join(project_root, "custom_checks", f"{check_name}.py")
        if os.path.exists(check_path):
            return check_path
        err_msg = f"[CacheManager Error] Custom check file missing: '{check_path}'"
        logger.error(err_msg)
        raise FileNotFoundError(err_msg)

    @staticmethod
    def _load_hashes(hash_file_path: str) -> Dict[str, Any]:
        default_structure = {
            "transformation_rules": {},
            "quality_gate": {},
            "schema_registry": {},
            "pipeline": {},
            "vars": {},
            "templates": {},
            "functions": {},
            "custom_checks": {},
        }

        if not os.path.exists(hash_file_path):
            logger.info(f"Hash index file not found at '{hash_file_path}'. Initializing empty hash structure.")
            return default_structure
        try:
            import yaml
            with open(hash_file_path, "r", encoding="utf-8") as f:
                content = yaml.safe_load(f) or {}
                if not isinstance(content, dict):
                    logger.warning(f"Invalid format in hash index '{hash_file_path}'. Re-initializing structure.")
                    return default_structure
                for k in default_structure:
                    content.setdefault(k, {})
                logger.debug(f"Loaded existing hash registry from '{hash_file_path}'")
                return content
        except Exception as e:
            logger.warning(f"Failed to read hash index at '{hash_file_path}': {str(e)}. Falling back to default.")
            return default_structure

    @staticmethod
    def _load_dependencies_map(deps_file_path: str) -> Dict[str, Any]:
        if not os.path.exists(deps_file_path):
            return {}
        try:
            with open(deps_file_path, "r", encoding="utf-8") as f:
                return json.load(f) or {}
        except Exception:
            return {}

    @staticmethod
    def _save_dependencies_map_atomic(deps_file_path: str, deps_data: Dict[str, Any]) -> None:
        unique_id = uuid.uuid4().hex
        temp_path = f"{deps_file_path}.tmp.{os.getpid()}_{unique_id}"
        try:
            with open(temp_path, "w", encoding="utf-8") as f:
                json.dump(deps_data, f, indent=4, ensure_ascii=False)
            os.replace(temp_path, deps_file_path)
        except Exception as e:
            if os.path.exists(temp_path):
                os.remove(temp_path)
            logger.error(f"Failed writing dependencies map to '{deps_file_path}': {str(e)}")

    @staticmethod
    def _save_json_atomic(json_path: str, data: Dict[str, Any]) -> None:
        unique_id = uuid.uuid4().hex
        temp_path = f"{json_path}.tmp.{os.getpid()}_{unique_id}"
        try:
            with open(temp_path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=4, ensure_ascii=False)
            os.replace(temp_path, json_path)
        except Exception as e:
            if os.path.exists(temp_path):
                os.remove(temp_path)
            logger.error(f"Failed writing compiled JSON cache to '{json_path}': {str(e)}", exc_info=True)
            raise

    @staticmethod
    def _save_hashes_atomic(hash_file_path: str, hash_data: Dict[str, Any]) -> None:
        import yaml
        unique_id = uuid.uuid4().hex
        temp_hash_path = f"{hash_file_path}.tmp.{os.getpid()}_{unique_id}"
        try:
            logger.debug(f"Saving updated hash index atomically to '{hash_file_path}'...")
            with open(temp_hash_path, "w", encoding="utf-8") as f:
                yaml.dump(hash_data, f, default_flow_style=False, sort_keys=True)
            os.replace(temp_hash_path, hash_file_path)
            logger.debug("Successfully saved hash registry.")
        except Exception as e:
            if os.path.exists(temp_hash_path):
                os.remove(temp_hash_path)
            logger.error(f"Failed writing hash index to '{hash_file_path}': {str(e)}", exc_info=True)

    @classmethod
    def get_or_compile(
        cls, project_root: str, subfolder: str, selector: str
    ) -> Dict[str, Any]:

        import yaml
        from yamlpipe.core.vars_manager import VariablesManager
        from yamlpipe.parser.quality_checks_parser import QualityChecksParser
        from yamlpipe.parser.transformation_parser import TransformationParser
        from yamlpipe.parser.pipline_parser import PipelineParser
        from yamlpipe.parser.schema_registry_parser import SchemaRegistryParser

        logger.info(f"Cache check initiated for subfolder='{subfolder}', selector='{selector}'")

        raw_target_path = cls._resolve_yaml_target(project_root, subfolder, selector)
        parsed_dir = os.path.join(project_root, "parsed", subfolder)
        os.makedirs(parsed_dir, exist_ok=True)

        parsed_locks_dir = os.path.join(parsed_dir, ".locks")
        global_locks_dir = os.path.join(project_root, "parsed", ".locks")

        os.makedirs(parsed_locks_dir, exist_ok=True)
        os.makedirs(global_locks_dir, exist_ok=True)

        clean_selector_name = os.path.basename(selector).rsplit(".", 1)[0]
        json_cache_path = os.path.join(parsed_dir, f"{clean_selector_name}.json")
        hash_file_path = os.path.join(project_root, "parsed", "parsed_hash.yml")

        # Dependency tracking file paths
        deps_file_name = None
        if subfolder == "quality_gate":
            deps_file_name = os.path.join(project_root, "parsed", "quality_gate_dependencies.json")
        elif subfolder == "transformation_rules":
            deps_file_name = os.path.join(project_root, "parsed", "transformation_rules_dependencies.json")
        elif subfolder == "schema_registry":
            deps_file_name = os.path.join(project_root, "parsed", "schema_registry_dependencies.json")

        resource_lock = ReentrantFileLock(os.path.join(parsed_locks_dir, f".lock_{clean_selector_name}"), timeout=30)
        hash_lock = ReentrantFileLock(os.path.join(global_locks_dir, ".hash_registry.lock"), timeout=30)

        try:
            with resource_lock:
                current_raw_hash = cls._get_target_hashes(raw_target_path)

                with hash_lock:
                    all_hashes = cls._load_hashes(hash_file_path)

                cached_hash = all_hashes.get(subfolder, {}).get(selector)
                recompile_reason = None

                # Check if primary target raw YAML content changed
                if cached_hash != current_raw_hash:
                    recompile_reason = f"Source YAML file/folder content changed for '{subfolder}/{selector}'"
                elif not os.path.exists(json_cache_path):
                    recompile_reason = f"Compiled JSON cache file missing at '{json_cache_path}'"

                # Validate dependencies if target YAML itself hasn't changed
                if not recompile_reason:
                    try:
                        with open(json_cache_path, "r", encoding="utf-8") as f:
                            cached_data = json.load(f)

                        var_deps = cached_data.get("ContainVarsFrom", [])
                        template_deps = cached_data.get("ContainTemplatesFrom", [])
                        func_deps = cached_data.get("ContainFunctionsFrom", [])
                        custom_check_deps = cached_data.get("ContainCustomChecksFrom", [])
                        schema_deps = cached_data.get("contain_schema_from", [])

                        # 1. Check Var Dependencies
                        for var_sel in var_deps:
                            var_path = cls._resolve_yaml_target(project_root, "vars", var_sel)
                            curr_var_hash = cls._get_target_hashes(var_path)
                            prev_var_hash = all_hashes.get("vars", {}).get(var_sel)
                            if curr_var_hash != prev_var_hash:
                                recompile_reason = f"Detected change in referenced variable (vars): '{var_sel}'"
                                logger.info(recompile_reason)
                                break

                        # 2. Check Template Dependencies
                        if not recompile_reason:
                            for tpl_sel in template_deps:
                                tpl_path = cls._resolve_yaml_target(project_root, "templates", tpl_sel)
                                curr_tpl_hash = cls._get_target_hashes(tpl_path)
                                prev_tpl_hash = all_hashes.get("templates", {}).get(tpl_sel)
                                if curr_tpl_hash != prev_tpl_hash:
                                    recompile_reason = f"Detected change in referenced template: '{tpl_sel}'"
                                    logger.info(recompile_reason)
                                    break

                        # 3. Check Custom Function Dependencies
                        if not recompile_reason:
                            for func_name in func_deps:
                                func_path = cls._resolve_function_path(project_root, func_name)
                                curr_func_hash = cls._compute_md5(func_path)
                                prev_func_hash = all_hashes.get("functions", {}).get(func_name)
                                if curr_func_hash != prev_func_hash:
                                    recompile_reason = f"Detected change in Python custom function: '{func_name}' ({func_path})"
                                    logger.info(recompile_reason)
                                    break

                        # 4. Check Custom Check Dependencies
                        if not recompile_reason:
                            for check_name in custom_check_deps:
                                check_path = cls._resolve_custom_check_path(project_root, check_name)
                                curr_check_hash = cls._compute_md5(check_path)
                                prev_check_hash = all_hashes.get("custom_checks", {}).get(check_name)
                                if curr_check_hash != prev_check_hash:
                                    recompile_reason = f"Detected change in Python custom quality check: '{check_name}' ({check_path})"
                                    logger.info(recompile_reason)
                                    break

                        # 5. Check Schema Registry Dependencies
                        if not recompile_reason:
                            for ref_name in schema_deps:
                                ref_path = cls._resolve_yaml_target(project_root, "schema_registry", ref_name)
                                curr_ref_hash = cls._get_target_hashes(ref_path)
                                prev_ref_hash = all_hashes.get("schema_registry", {}).get(ref_name)
                                if curr_ref_hash != prev_ref_hash:
                                    recompile_reason = f"Detected change in referenced schema: '{ref_name}'"
                                    logger.info(recompile_reason)
                                    break

                        # 6. Check via specific subfolder dependencies map if available
                        if not recompile_reason and deps_file_name:
                            deps_map = cls._load_dependencies_map(deps_file_name)
                            selector_deps = deps_map.get(clean_selector_name, {})

                            if subfolder in ("quality_gate", "transformation_rules"):
                                check_or_func_key = "custom_checks_from" if subfolder == "quality_gate" else "functions_from"
                                for cc_entry in selector_deps.get(check_or_func_key, []):
                                    for name_key, recorded_hash in cc_entry.items():
                                        try:
                                            if subfolder == "quality_gate":
                                                target_path = cls._resolve_custom_check_path(project_root, name_key)
                                            else:
                                                target_path = cls._resolve_function_path(project_root, name_key)

                                            if cls._compute_md5(target_path) != recorded_hash:
                                                recompile_reason = f"Drift detected in dependency mapping for '{name_key}'"
                                                logger.info(recompile_reason)
                                                break
                                        except Exception:
                                            pass
                                    if recompile_reason:
                                        break

                                if not recompile_reason:
                                    for var_entry in selector_deps.get("vars_from", []):
                                        for v_name, recorded_hash in var_entry.items():
                                            try:
                                                v_path = cls._resolve_yaml_target(project_root, "vars", v_name)
                                                if cls._get_target_hashes(v_path) != recorded_hash:
                                                    recompile_reason = f"Drift detected in dependency mapping for var: '{v_name}'"
                                                    logger.info(recompile_reason)
                                                    break
                                            except Exception:
                                                pass
                                        if recompile_reason:
                                            break

                            elif subfolder == "schema_registry":
                                for schema_entry in selector_deps.get("contain_schema_from", []):
                                    for ref_name, recorded_hash in schema_entry.items():
                                        try:
                                            ref_path = cls._resolve_yaml_target(project_root, "schema_registry", ref_name)
                                            if cls._get_target_hashes(ref_path) != recorded_hash:
                                                recompile_reason = f"Drift detected in schema dependency mapping for '{ref_name}'"
                                                logger.info(recompile_reason)
                                                break
                                        except Exception:
                                            pass
                                    if recompile_reason:
                                        break

                        if not recompile_reason:
                            logger.info(f"[Cache HIT] Loaded valid compiled JSON cache for '{subfolder}/{selector}'")
                            return cached_data

                    except Exception as e:
                        recompile_reason = f"Failed to validate cached dependencies: {str(e)}"
                        logger.warning(f"Cache validation error for '{subfolder}/{selector}': {str(e)}. Triggering recompile.")

                # Cache MISS -> Parse and re-index
                logger.info(f"[Cache MISS] Compiling '{subfolder}/{selector}' -> Reason: {recompile_reason}")

                all_referenced_vars = set()

                if os.path.isdir(raw_target_path):
                    logger.debug(f"Processing folder-based config at '{raw_target_path}'")
                    file_map: Dict[str, Dict[str, Any]] = {}
                    for fname in sorted(os.listdir(raw_target_path)):
                        if fname.endswith((".yaml", ".yml")):
                            key_name = fname.rsplit(".", 1)[0]
                            full_file_path = os.path.join(raw_target_path, fname)
                            with open(full_file_path, "r", encoding="utf-8") as f:
                                file_map[key_name] = yaml.safe_load(f) or {}

                    if subfolder in ("transformation_rules", "quality_gate", "pipeline"):
                        logger.debug("Extracting variables from folder configs...")
                        for k, single_cfg in file_map.items():
                            parsed_cfg, ref_vars = VariablesManager.extract_vars_and_parse(single_cfg, project_root)
                            file_map[k] = parsed_cfg
                            all_referenced_vars.update(ref_vars)

                    referenced_keys = {cfg.get("run_ref") for cfg in file_map.values() if cfg.get("run_ref")}
                    terminal_keys = set(file_map.keys()) - referenced_keys

                    if not terminal_keys:
                        err_msg = f"[CacheManager Error] Circular reference or missing root in folder '{selector}'"
                        logger.error(err_msg)
                        raise ValueError(err_msg)

                    entry_key = next(iter(terminal_keys))
                    entry_config = file_map[entry_key]

                    if subfolder == "transformation_rules":
                        logger.info("Executing TransformationParser for folder configuration...")
                        compiled_result = TransformationParser.parse(entry_config, file_map=file_map)
                    elif subfolder == "quality_gate":
                        logger.info("Executing QualityChecksParser for folder configuration...")
                        compiled_result = QualityChecksParser.parse_quality_checks(entry_config)
                    elif subfolder == "pipeline":
                        logger.info("Executing PipelineParser for folder configuration...")
                        compiled_result = PipelineParser.parse(entry_config)
                    elif subfolder == "schema_registry":
                        logger.info("Executing SchemaRegistryParser for folder configuration...")
                        compiled_result = SchemaRegistryParser.parse(
                            entry_config,
                            project_root=project_root,
                            current_selector=clean_selector_name,
                        )
                    else:
                        compiled_result = entry_config
                else:
                    logger.debug(f"Processing single-file config at '{raw_target_path}'")
                    with open(raw_target_path, "r", encoding="utf-8") as f:
                        raw_cfg = yaml.safe_load(f) or {}

                    if subfolder in ("transformation_rules", "quality_gate", "pipeline"):
                        raw_cfg, ref_vars = VariablesManager.extract_vars_and_parse(raw_cfg, project_root)
                        all_referenced_vars.update(ref_vars)

                    if subfolder == "transformation_rules":
                        compiled_result = TransformationParser.parse(raw_cfg)
                    elif subfolder == "quality_gate":
                        compiled_result = QualityChecksParser.parse_quality_checks(raw_cfg)
                    elif subfolder == "pipeline":
                        compiled_result = PipelineParser.parse(raw_cfg)
                    elif subfolder == "schema_registry":
                        compiled_result = SchemaRegistryParser.parse(
                            raw_cfg,
                            project_root=project_root,
                            current_selector=clean_selector_name,
                        )
                    else:
                        compiled_result = raw_cfg

                if isinstance(compiled_result, dict) and all_referenced_vars:
                    existing_vars = set(compiled_result.get("ContainVarsFrom", []))
                    compiled_result["ContainVarsFrom"] = sorted(existing_vars.union(all_referenced_vars))

                # Persist compiled JSON atomically
                cls._save_json_atomic(json_cache_path, compiled_result)

                # Update dependency tracking JSON and hash registry
                with hash_lock:
                    all_hashes = cls._load_hashes(hash_file_path)
                    all_hashes.setdefault(subfolder, {})[selector] = current_raw_hash

                    if subfolder == "schema_registry":
                        schema_refs = compiled_result.get("contain_schema_from", [])
                        dep_entries = []
                        for ref_name in schema_refs:
                            ref_path = cls._resolve_yaml_target(project_root, "schema_registry", ref_name)
                            ref_hash = cls._get_target_hashes(ref_path)
                            all_hashes.setdefault("schema_registry", {})[ref_name] = ref_hash
                            dep_entries.append({ref_name: ref_hash})

                        if deps_file_name:
                            deps_map = cls._load_dependencies_map(deps_file_name)
                            deps_map[clean_selector_name] = {"contain_schema_from": dep_entries}
                            cls._save_dependencies_map_atomic(deps_file_name, deps_map)

                    cls._save_hashes_atomic(hash_file_path, all_hashes)

                logger.info(f"Successfully compiled and cached '{subfolder}/{selector}' -> '{json_cache_path}'")
                return compiled_result

        except Timeout:
            err_msg = f"[CacheManager Error] Timed out acquiring lock for '{subfolder}/{selector}'"
            logger.error(err_msg)
            raise TimeoutError(err_msg)