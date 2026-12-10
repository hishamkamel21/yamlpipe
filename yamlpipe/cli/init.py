import os
import sys
import click
from yamlpipe.yamlpipe.setter import set_project
from yamlpipe.yamlpipe.utility.logger import get_logger

logger = get_logger("[ CLI Init ]")


@click.command(name="init")
@click.option(
    "-n",
    "--name",
    required=True,
    help="Name or directory path for the new project.",
)
def init_cmd(name: str):
    """Initializes a new yamlpipe project directory structure."""
    try:
        click.echo(f"Initializing yamlpipe project '{name}'...")
        project_yml_path = set_project(project_dir=name)
        click.secho(
            f"Successfully initialized project at: {os.path.dirname(project_yml_path)}",
            fg="green",
            bold=True,
        )
    except Exception as e:
        click.secho(f"Error initializing project: {str(e)}", fg="red", err=True)
        logger.error(f"Project initialization failed: {str(e)}", exc_info=True)
        sys.exit(1)