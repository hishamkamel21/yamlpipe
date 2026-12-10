import logging
from typing import Any, Dict, Union

from yamlpipe.yamlpipe.utility.logger import get_logger

logger = get_logger("[ PipelineParser ]")


class PipelineParser:

    @classmethod
    def parse(cls, raw_config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Parses raw YAML pipeline configuration and structures it into JSON-compatible format.
        Does not apply transformation or quality rule expansion, preserving pipeline stage declarations.

        :param raw_config: Loaded raw YAML object/dictionary.
        :return: Standardized dictionary containing pipeline execution stages.
        """
        if not isinstance(raw_config, dict):
            raise TypeError(f"[PipelineParser Error] Expected raw_config as dict, got {type(raw_config).__name__}")

        logger.debug("Parsing pipeline YAML structure into compiled dictionary payload.")

        # Ensure top-level structure is normalized
        compiled_pipeline = {
            "stages": raw_config.get("stages", []),
            "ContainVarsFrom": raw_config.get("ContainVarsFrom", []),
            "ContainTemplatesFrom": raw_config.get("ContainTemplatesFrom", []),
            "ContainFunctionsFrom": raw_config.get("ContainFunctionsFrom", []),
            "ContainCustomChecksFrom": raw_config.get("ContainCustomChecksFrom", []),
        }

        # Transfer any root-level metadata properties if present
        for key, value in raw_config.items():
            if key not in compiled_pipeline:
                compiled_pipeline[key] = value

        return compiled_pipeline