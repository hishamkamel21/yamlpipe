import os
import sys
import click
from typing import Optional

from yamlpipe.getter import Getter
from yamlpipe.utility.helper import Helper
from yamlpipe.utility.logger import get_logger

logger = get_logger("[ CLI Parser ]")


@click.command(name="parse")
@click.option(
    "-t",
    "--target",
    required=True,
    type=click.Choice(
        ["transformation_rules", "quality_gate", "schema_registry", "pipeline", "vars"],
        case_sensitive=False,
    ),
    help="Target YAML configuration folder to compile.",
)
@click.option(
    "-s",
    "--selector",
    required=False,
    default=None,
    help="Specific YAML selector/filename to compile. If omitted, all files in target are parsed.",
)
@click.option(
    "-p",
    "--project-dir",
    required=False,
    default=None,
    help="Explicit project root directory.",
)
def parse_cmd(target: str, selector: Optional[str], project_dir: Optional[str]):
    """Compiles raw YAML configurations into parsed JSON caches."""
    try:
        project_root = Helper.find_project_root(explicit_project_dir=project_dir)
        click.secho(f"Target Project Root: {project_root}", fg="cyan")

        getter_methods = {
            "transformation_rules": Getter.get_transformation_rules,
            "quality_gate": Getter.get_quality_rules,
            "schema_registry": Getter.get_schema,
            "pipeline": Getter.get_pipeline,
            "vars": Getter.get_vars,
        }

        compile_fn = getter_methods[target.lower()]

        # Option A: Single Selector Compilation
        if selector:
            click.echo(f"Parsing '{target}' selector: {selector}...")
            compile_fn(selector=selector, project_dir=project_root, for_cli=True)
            click.secho(f"Successfully compiled '{selector}'.", fg="green", bold=True)
            return

        # Option B: Batch Compilation for all files in target folder
        if target.lower() in ("vars", "pipeline"):
            target_base = os.path.join(project_root, target.lower())
        else:
            target_base = os.path.join(project_root, "yaml_configs", target.lower())

        if not os.path.exists(target_base):
            click.secho(f"Directory not found: '{target_base}'", fg="red", err=True)
            sys.exit(1)

        yaml_files = [
            f for f in os.listdir(target_base)
            if f.endswith((".yaml", ".yml")) and not f.startswith((".", "_"))
        ]

        if not yaml_files:
            click.secho(f"No YAML configurations found in '{target_base}'.", fg="yellow")
            return

        click.echo(f"Parsing all ({len(yaml_files)}) file(s) in target '{target}'...")
        for fname in sorted(yaml_files):
            click.echo(f" -> Compiling {fname}...")
            compile_fn(selector=fname, project_dir=project_root, for_cli=True)

        click.secho(
            f"Successfully compiled all {len(yaml_files)} configuration(s) for '{target}'.",
            fg="green",
            bold=True,
        )

    except Exception as e:
        click.secho(f"Parse failure: {str(e)}", fg="red", err=True)
        logger.error(f"CLI Parse command failed: {str(e)}", exc_info=True)
        sys.exit(1)