import logging
from typing import Any, Dict, List, Optional, Tuple, Union
from pyspark.sql import DataFrame

from yamlpipe.getter import Getter
from yamlpipe.core.transformation_manager import apply_transformations
from yamlpipe.core.quality_manager import QualityManager

logger = logging.getLogger("[ PipelineManager ]")


class PipelineManager:

    @classmethod
    def run_pipeline(
        cls,
        df: DataFrame,
        selector: str,
        project_dir: Optional[str] = None,
        batch_id: Any = None,
        **kwargs: Any
    ) -> Union[DataFrame, Tuple[Any, ...]]:
        """
        Executes a multi-stage pipeline using manifest rules.

        :param df: Input PySpark DataFrame.
        :param selector: The selector name of the pipeline manifest in yaml_configs/pipeline.
        :param project_dir: Optional root directory path of the project.
        :param kwargs: Global keyword arguments passed downstream.
        :return: Standard DataFrame, (valid_df, invalid_df), or tuple including metric DataFrames.
        """
        if not isinstance(df, DataFrame):
            raise TypeError(f"[PipelineManager Error] Expected 'df' as PySpark DataFrame, got {type(df).__name__}")

        logger.info(f"Initiating pipeline execution for selector: '{selector}'")

        pipeline_config = Getter.get_pipeline(selector=selector, project_dir=project_dir)
        stages = pipeline_config.get("stages", [])

        current_df = df
        valid_df: Optional[DataFrame] = None
        invalid_df: Optional[DataFrame] = None
        collected_metrics: List[Any] = []

        has_split_occurred = False

        for stage_idx, stage_item in enumerate(stages, 1):
            if not isinstance(stage_item, dict) or "run" not in stage_item:
                logger.warning(f"Stage {stage_idx} in '{selector}' is malformed. Skipping.")
                continue

            run_config = stage_item["run"]

            # -----------------------------------------------------------------
            # Branch 1: Transformation Rules
            # -----------------------------------------------------------------
            if "transformation_rules" in run_config:
                rules_selector = run_config["transformation_rules"]
                on_valid = run_config.get("on_valid", False)
                on_invalid = run_config.get("on_invalid", False)

                if (on_valid or on_invalid) and not has_split_occurred:
                    raise ValueError(
                        f"[PipelineManager Error] Stage {stage_idx} in '{selector}' specifies 'on_valid' or 'on_invalid', "
                        "but no Quality Gate with action='split' was executed prior to this stage."
                    )

                logger.info(f"Executing Stage {stage_idx} [Transformation Rules]: '{rules_selector}'")

                trans_manifest = Getter.get_transformation_rules(
                    selector=rules_selector, project_dir=project_dir
                )

                if on_valid:
                    if valid_df is None:
                        raise ValueError(f"[PipelineManager Error] Stage {stage_idx}: 'valid_df' is None.")
                    valid_df = apply_transformations(
                        parsed_config=trans_manifest, df=valid_df, **kwargs
                    )
                    current_df = valid_df
                elif on_invalid:
                    if invalid_df is None:
                        raise ValueError(f"[PipelineManager Error] Stage {stage_idx}: 'invalid_df' is None.")
                    invalid_df = apply_transformations(
                        parsed_config=trans_manifest, df=invalid_df, **kwargs
                    )
                else:
                    current_df = apply_transformations(
                        parsed_config=trans_manifest, df=current_df, **kwargs
                    )

            # -----------------------------------------------------------------
            # Branch 2: Quality Gate
            # -----------------------------------------------------------------
            elif "quality_gate" in run_config:
                qg_selector = run_config["quality_gate"]
                
                # Extract all options configured in YAML stage run block
                qg_options = {
                    "action": run_config.get("action", "filter"),
                    "show_monitor_metrics": run_config.get("show_monitor_metrics", False),
                    "persist_df": run_config.get("persist_df", False)
                }

                # Include any additional parameters from run_config while avoiding duplication
                for key, val in run_config.items():
                    if key not in ("quality_gate", "action", "show_monitor_metrics", "persist_df"):
                        qg_options[key] = val

                action = str(qg_options["action"]).lower()
                logger.info(f"Executing Stage {stage_idx} [Quality Gate]: '{qg_selector}' (Action: {action})")

                qg_manifest = Getter.get_quality_rules(
                    selector=qg_selector, project_dir=project_dir
                )

                # Target input DataFrame for Quality Gate
                target_df = valid_df if has_split_occurred and valid_df is not None else current_df

                # Combine run configuration options with overall execution kwargs
                qg_results = QualityManager.apply_checks(
                    parsed_config=qg_manifest,
                    batch_id=batch_id,
                    df=target_df,
                    **qg_options,
                    **kwargs
                )

                # Ensure results are consistently tuple-formatted for parsing
                results_tuple = qg_results if isinstance(qg_results, tuple) else (qg_results,)

                if action == "split":
                    has_split_occurred = True
                    valid_df = results_tuple[0]
                    invalid_df = results_tuple[1]
                    current_df = valid_df
                    
                    # Store any extra metrics DataFrames returned after valid and invalid DataFrames
                    if len(results_tuple) > 2:
                        collected_metrics.extend(results_tuple[2:])
                else:
                    has_split_occurred = False
                    current_df = results_tuple[0]
                    
                    # Store any extra metrics DataFrames returned after primary output DataFrame
                    if len(results_tuple) > 1:
                        collected_metrics.extend(results_tuple[1:])

            else:
                logger.warning(f"Stage {stage_idx} contained an unrecognized run target: {run_config}")

        logger.info(f"Pipeline execution completed successfully for '{selector}'.")

        # -----------------------------------------------------------------
        # Final Return Formatting
        # -----------------------------------------------------------------
        if has_split_occurred:
            return (valid_df, invalid_df, *collected_metrics) if collected_metrics else (valid_df, invalid_df)
        
        return (current_df, *collected_metrics) if collected_metrics else current_df