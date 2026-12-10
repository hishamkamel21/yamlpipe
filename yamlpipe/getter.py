import logging
from typing import Any, Dict, Optional
from yamlpipe.yamlpipe.core.cache_manager import CacheManager
from yamlpipe.yamlpipe.utility.helper import Helper

logger = logging.getLogger("[ Getter ]")


class Getter:

    @classmethod
    def get_quality_rules(
        cls, selector: str, project_dir: Optional[str] = None, for_cli: bool = False
    ) -> Optional[Dict[str, Any]]:
        """Loads compiled/cached Quality Gate configuration as parsed JSON dict."""
        project_root = Helper.find_project_root(explicit_project_dir=project_dir)
        clean_selector = selector.rsplit(".", 1)[0] if selector.endswith((".yaml", ".yml")) else selector

        result = CacheManager.get_or_compile(
            project_root=project_root, subfolder="quality_gate", selector=clean_selector
        )
        return None if for_cli else result

    @classmethod
    def get_transformation_rules(
        cls, selector: str, project_dir: Optional[str] = None, for_cli: bool = False
    ) -> Optional[Dict[str, Any]]:
        """Loads compiled Transformation Rules configuration via CacheManager."""
        project_root = Helper.find_project_root(explicit_project_dir=project_dir)
        clean_selector = selector.rsplit(".", 1)[0] if selector.endswith((".yaml", ".yml")) else selector

        result = CacheManager.get_or_compile(
            project_root=project_root, subfolder="transformation_rules", selector=clean_selector
        )
        return None if for_cli else result

    @classmethod
    def get_vars(
        cls, selector: str, project_dir: Optional[str] = None, for_cli: bool = False
    ) -> Optional[Dict[str, Any]]:
        """Loads compiled/cached variables configuration as parsed JSON dict."""
        project_root = Helper.find_project_root(explicit_project_dir=project_dir)
        clean_selector = selector.rsplit(".", 1)[0] if selector.endswith((".yaml", ".yml")) else selector

        result = CacheManager.get_or_compile(
            project_root=project_root, subfolder="vars", selector=clean_selector
        )
        return None if for_cli else result

    @classmethod
    def get_pipeline(
        cls, selector: str, project_dir: Optional[str] = None, for_cli: bool = False
    ) -> Optional[Dict[str, Any]]:
        """Retrieves and compiles target pipeline YAML manifest from root project_root/pipeline."""
        root = Helper.find_project_root(explicit_project_dir=project_dir)
        clean_selector = selector.rsplit(".", 1)[0] if selector.endswith((".yaml", ".yml")) else selector

        logger.info(f"Retrieving pipeline configuration for selector '{selector}'")

        result = CacheManager.get_or_compile(
            project_root=root, subfolder="pipeline", selector=clean_selector
        )
        return None if for_cli else result