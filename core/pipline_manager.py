import logging
from typing import Any, Dict, Optional, Tuple, Union
from pyspark.sql import DataFrame

from yamlpipe.getter import Getter
from yamlpipe.core.transformation_manager import apply_transformations
from yamlpipe.core.quality_manager import QualityManager  # Adjust import according to your package layout

logger = logging.getLogger("[ PipelineManager ]")


class PipelineManager:

    @classmethod
    def run_pipeline(
        cls,
        df: DataFrame,
        selector: str,
        project_dir: Optional[str] = None,
        **kwargs: Any
    ) -> Union[DataFrame, Tuple[DataFrame, Optional[DataFrame]]]:
        """
        Executes a multi-stage pipeline using manifest rules.

        :param df: Input PySpark DataFrame.
        :param selector: The selector name of the pipeline manifest in yaml_configs/pipeline.
        :param project_dir: Optional root directory path of the project.
        :param kwargs: Keyword arguments passed downstream to Quality or Transformation operations.
        :return: Processed PySpark DataFrame or tuple of (valid_df, invalid_df) if split quality gate is executed.
        """
        if not isinstance(df, DataFrame):
            raise TypeError(f"[PipelineManager Error] Expected 'df' as PySpark DataFrame, got {type(df).__name__}")

        logger.info(f"Initiating pipeline execution for selector: '{selector}'")

        pipeline_config = Getter.get_pipeline(selector=selector, project_dir=project_dir)
        stages = pipeline_config.get("stages", [])

        current_df = df
        valid_df: Optional[DataFrame] = None
        invalid_df: Optional[DataFrame] = None

        # Tracks whether a Quality Gate with action="split" has been executed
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

                # Validation Rule: Cannot target valid/invalid branch if no split occurred
                if (on_valid or on_invalid) and not has_split_occurred:
                    raise ValueError(
                        f"[PipelineManager Error] Stage {stage_idx} in '{selector}' specifies 'on_valid' or 'on_invalid', "
                        "but no Quality Gate with action='split' was executed prior to this stage."
                    )

                logger.info(f"Executing Stage {stage_idx} [Transformation Rules]: '{rules_selector}'")

                # Fetch transformation manifest
                trans_manifest = Getter.get_transformation_rules(
                    selector=rules_selector, project_dir=project_dir
                )

                # Determine target DataFrame(s) based on configuration
                if on_valid:
                    if valid_df is None:
                        raise ValueError(f"[PipelineManager Error] Stage {stage_idx}: 'valid_df' is None.")
                    valid_df = apply_transformations(
                        parsed_config=trans_manifest, df=valid_df, **kwargs
                    )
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
                action = run_config.get("action", "filter")
                show_metrics = run_config.get("show_monitor_metrics", False)

                logger.info(f"Executing Stage {stage_idx} [Quality Gate]: '{qg_selector}' (Action: {action})")

                # Fetch quality gate manifest
                qg_manifest = Getter.get_quality_rules(
                    selector=qg_selector, project_dir=project_dir
                )

                # Pass options directly into QualityManager entry point
                qg_results = QualityManager.apply_checks(
                    parsed_config=qg_manifest,
                    df=current_df,
                    action=action,
                    show_monitor_metrics=show_metrics,
                    **kwargs
                )

                if action.lower() == "split":
                    has_split_occurred = True
                    if show_metrics:
                        # Return format when metrics enabled: (valid_df, invalid_df, *metrics_dfs)
                        valid_df, invalid_df = qg_results[0], qg_results[1]
                    else:
                        valid_df, invalid_df = qg_results[0], qg_results[1]
                    
                    # Subsequent stages target valid_df by default unless specified otherwise
                    current_df = valid_df
                else:
                    # 'keep' action returns single DataFrame (or tuple with metrics)
                    has_split_occurred = False
                    current_df = qg_results[0] if isinstance(qg_results, tuple) else qg_results

            else:
                logger.warning(f"Stage {stage_idx} contained an unrecognized run target: {run_config}")

        logger.info(f"Pipeline execution completed successfully for '{selector}'.")

        if has_split_occurred:
            return valid_df, invalid_df
        return current_df