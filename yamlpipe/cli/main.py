import click
from yamlpipe.yamlpipe.cli.init import init_cmd
from yamlpipe.yamlpipe.cli.parser import parse_cmd
from yamlpipe.yamlpipe.cli.clean import clean_cmd


@click.group()
def main():
    """yamlpipe CLI - Declarative PySpark Data Pipelines."""
    pass


# Register CLI Subcommands
main.add_command(init_cmd)
main.add_command(parse_cmd)
main.add_command(clean_cmd)

if __name__ == "__main__":
    main()