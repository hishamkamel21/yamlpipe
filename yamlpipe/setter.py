import os
import json
from yamlpipe.utility.logger import get_logger, attach_file_logger, find_project_root

logger = get_logger("ProjectSetter")

DEFAULT_THRESHOLDS_YML = """schema_level:

columns_and_table_level:
"""


def set_project(project_dir: str = ".") -> str:
    """Creates project directory structure including raw YAML configs, custom modules,
    variable definitions, compilation cache directories, pipe_project.json,
    thresholds.yml, dependency tracking JSON files, default utility functions,
    pipe.log, and .gitignore file inside the target project directory.
    """
    try:
        target_dir = os.path.abspath(project_dir)
        os.makedirs(target_dir, exist_ok=True)

        # 1. Attach file logger directly to target_dir BEFORE creating files or logging
        attach_file_logger(target_dir)

        logger.info(f"Initializing project setup at target directory: {target_dir}")

        functions_dir = os.path.join(target_dir, "functions")
        parsed_dir = os.path.join(target_dir, "parsed")

        # Physical directories inside project_dir
        folders = [
            os.path.join(target_dir, "custom_checks"),
            functions_dir,
            os.path.join(target_dir, "pipeline"),  # Root level pipeline folder
            os.path.join(target_dir, "vars"),
            os.path.join(target_dir, "yaml_configs", "transformation_rules"),
            os.path.join(target_dir, "yaml_configs", "quality_gate"),
            os.path.join(target_dir, "yaml_configs", "schema_registry"),
            # Dynamic Compilation Cache Folders
            parsed_dir,
            os.path.join(parsed_dir, "transformation_rules"),
            os.path.join(parsed_dir, "quality_gate"),
            os.path.join(parsed_dir, "schema_registry"),
            os.path.join(parsed_dir, "pipeline"),
            os.path.join(parsed_dir, "vars"),
        ]

        for folder in folders:
            os.makedirs(folder, exist_ok=True)
            logger.info(f"Created directory: {folder}")

        # 1.1. Initialize empty dependency maps inside parsed/ root
        for dep_file_name in (
            "quality_gate_dependencies.json",
            "transformation_rules_dependencies.json",
            "schema_registry_dependencies.json",
        ):
            dep_file_path = os.path.join(parsed_dir, dep_file_name)
            if not os.path.exists(dep_file_path):
                with open(dep_file_path, "w", encoding="utf-8") as f:
                    json.dump({}, f, indent=4)
                logger.info(f"Initialized empty dependency tracker at: {dep_file_path}")

        # 2. Write default function files inside functions/
        map_values_code = '''def sql_literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def map_values(col, mapping_list, rlike=False):
    when_exprs = []

    for value in mapping_list:
        map_to = value.get("map_to")
        map_from = value.get("map_from", [])

        if not map_from:
            continue

        target_col = f"{col}"

        if rlike:
            pattern = "|".join(
                str(m).lower() for m in map_from
            )
            condition = (
                f"{target_col} RLIKE {sql_literal(pattern)}"
            )
        else:
            quoted_from = ", ".join(
                sql_literal(str(m).lower())
                for m in map_from
            )
            condition = f"{target_col} IN ({quoted_from})"

        expr = (
            f"WHEN {condition} "
            f"THEN {sql_literal(map_to)}"
        )
        when_exprs.append(expr)

    if not when_exprs:
        return "NULL"

    formatted_when = "\\n        ".join(when_exprs)

    return f\"\"\"CASE
        {formatted_when}
    END\"\"\"
'''

        fix_diff_formats_code = '''def fix_diff_formats(col, target="date"):
    formats_dict = {
        "date": [
            "YYYY-MM-DD",
            "YYYY/MM/DD",
            "YYYY.MM.DD",
            "DD/MM/YYYY",
            "DD-MM-YYYY",
            "DD.MM.YYYY",
            "MM/DD/YYYY",
            "MM-DD-YYYY",
            "MM.DD.YYYY",
            "YYYYMMDD",
            "DDMMYYYY",
            "MMDDYYYY",
            "YYYY-Mon-DD",
            "DD-Mon-YYYY",
            "DD-Month-YYYY",
            "Mon DD, YYYY",
            "Month DD, YYYY",
            "YY-MM-DD",
            "DD/MM/YY",
            "MM/DD/YY",
            "YYMMDD"
        ],
        "timestamp": [
            "YYYY-MM-DD HH24:MI:SS",
            "YYYY-MM-DDTHH24:MI:SS",
            "YYYY/MM/DD HH24:MI:SS",
            "YYYY.MM.DD HH24:MI:SS",
            "YYYY-MM-DD HH24:MI:SS.FF",
            "YYYY-MM-DDTHH24:MI:SS.FF",
            "YYYY-MM-DD HH24:MI:SS.FF3",
            "YYYY-MM-DDTHH24:MI:SS.FF3",
            "YYYY-MM-DD HH24:MI:SS.FF6",
            "YYYY-MM-DDTHH24:MI:SS.FF6",
            "DD/MM/YYYY HH24:MI:SS",
            "DD-MM-YYYY HH24:MI:SS",
            "DD/MM/YYYY HH24:MI:SS.FF",
            "MM/DD/YYYY HH24:MI:SS",
            "MM-DD-YYYY HH24:MI:SS",
            "MM/DD/YYYY HH24:MI:SS.FF",
            "YYYY-MM-DD HH12:MI:SS AM",
            "YYYY-MM-DDTHH12:MI:SS AM",
            "MM/DD/YYYY HH12:MI:SS AM",
            "DD/MM/YYYY HH12:MI:SS AM",
            "YYYY-MM-DD HH12:MI:SS.FF AM",
            "YYYYMMDDHH24MISS",
            "YYYYMMDDTHH24MISS",
            "YYYYMMDDHH24MISSFF3"
        ]
    }
    
    target_lower = target.lower()
    formats_list = formats_dict.get(target_lower, formats_dict["date"])
    
    if target_lower == "timestamp":
        func_name = "TRY_TO_TIMESTAMP"
    else:
        func_name = "TRY_TO_DATE"
        
    exprs = []
    for fmt in formats_list:
        expr = f"{func_name}({col}, '{fmt}')"
        exprs.append(expr)
        
    formatted_exprs = ",\\n        ".join(exprs)
    
    coalesce_expr = f\"\"\"COALESCE(
        {formatted_exprs}
    )\"\"\"
    
    return coalesce_expr
'''

        map_values_path = os.path.join(functions_dir, "map_values.py")
        with open(map_values_path, "w", encoding="utf-8") as f:
            f.write(map_values_code)
        logger.info(f"Generated default function module at: {map_values_path}")

        fix_diff_formats_path = os.path.join(functions_dir, "fix_diff_formats.py")
        with open(fix_diff_formats_path, "w", encoding="utf-8") as f:
            f.write(fix_diff_formats_code)
        logger.info(f"Generated default function module at: {fix_diff_formats_path}")

        # 3. Create pipe_project.json with project name and monitor_metrics initialized to None
        project_config = {
            "project": {
                "name": os.path.basename(target_dir),
                "monitor_metrics": {
                    "data_summary": None,
                    "per_column": None,
                    "per_error_type": None,
                    "schema_monitor_summary": None,
                    "schema_monitor_details": None,
                },
            }
        }

        project_json_path = os.path.join(target_dir, "pipe_project.json")
        with open(project_json_path, "w", encoding="utf-8") as f:
            json.dump(project_config, f, indent=4, ensure_ascii=False)

        logger.info(f"Generated root project config at: {project_json_path}")

        # 3.1. Create thresholds.yml with top-level keys only
        thresholds_path = os.path.join(target_dir, "thresholds.yml")
        with open(thresholds_path, "w", encoding="utf-8") as f:
            f.write(DEFAULT_THRESHOLDS_YML)
        logger.info(f"Generated root thresholds config at: {thresholds_path}")

        # 4. Create .gitignore inside target_dir
        gitignore_path = os.path.join(target_dir, ".gitignore")
        gitignore_content = "/parsed\npipe.log\n"

        with open(gitignore_path, "w", encoding="utf-8") as f:
            f.write(gitignore_content)

        logger.info(f"Generated .gitignore at: {gitignore_path}")

        return project_json_path

    except Exception as e:
        logger.error(f"Failed to set project structure: {str(e)}")
        raise RuntimeError(f"Error while setting project structure: {str(e)}") from e