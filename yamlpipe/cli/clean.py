import sys
import click
from typing import Optional

from yamlpipe.yamlpipe.cleaner import clean
from yamlpipe.yamlpipe.utility.helper import Helper
from yamlpipe.yamlpipe.utility.logger import get_logger

logger = get_logger("[ CLI Clean ]")


@click.command(name="clean")
@click.option(
    "-s",
    "--selector",
    required=False,
    default=None,
    help="Target cache to clean (e.g., 'all', 'transformation_rules', 'quality_gate', 'vars', 'hashes', or a specific file selector). Defaults to 'all'.",
)
@click.option(
    "-p",
    "--project-dir",
    required=False,
    default=None,
    help="Explicit project root directory.",
)
def clean_cmd(selector: Optional[str], project_dir: Optional[str]):
    """Cleans up parsed JSON caches, locks, or hash index files."""
    try:
        project_root = Helper.find_project_root(explicit_project_dir=project_dir)
        target_desc = selector if selector else "all"

        click.echo(f"Cleaning caches for target '{target_desc}' at: {project_root}...")
        clean(selector=selector, project_root=project_root)
        click.secho(f"Successfully cleaned cache for '{target_desc}'.", fg="green", bold=True)

    except Exception as e:
        click.secho(f"Clean operation failed: {str(e)}", fg="red", err=True)
        logger.error(f"CLI Clean command failed: {str(e)}", exc_info=True)
        sys.exit(1)