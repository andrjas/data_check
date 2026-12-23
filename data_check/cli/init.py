from pathlib import Path

import click

from data_check.config import DataCheckConfig
from data_check.utils import scaffold

from .common import common_options


@click.command()
@common_options
@click.option(
    "--pipeline",
    "-p",
    is_flag=True,
    help="create a pipeline",
)
@click.argument("path", nargs=1, type=click.Path())
@click.pass_context
def init(  # noqa: PLR0913, PLR0917
    ctx: click.Context,
    path: str | Path,
    connection: str = "",
    workers: int = DataCheckConfig.parallel_workers,
    use_process: bool = DataCheckConfig.use_process,
    config: str | Path = DataCheckConfig.config_path,
    verbose: bool = False,
    traceback: bool = False,
    quiet: bool = False,
    log: str | Path | None = None,
    pipeline: bool = False,
):
    "Create a data_check project or pipeline."
    if pipeline:
        print(f"create pipeline {path}")
        scaffold.create_pipeline(Path(path))
    else:
        print(f"create {path}")
        scaffold.create_project(Path(path))
