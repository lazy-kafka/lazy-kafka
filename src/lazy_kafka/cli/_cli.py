"""Main CLI app to manage common config."""

from __future__ import annotations

import logging
import tomllib
from typing import Annotated

import typer
from rich import print
from rich.logging import RichHandler

from lazy_kafka import __version__
from lazy_kafka._cli_options import (
    ConfigFileOption,
    ProfileOption,
    load_config,
    resolve_options,
)
from lazy_kafka.config import Configuration, ConfigurationError
from lazy_kafka.plugin import iter_plugins, load_builtin_plugins

__all__ = ["app"]


def _set_up_logging(level="INFO"):
    FORMAT = "%(message)s"
    logging.basicConfig(
        level=level, format=FORMAT, datefmt="[%X]", handlers=[RichHandler(markup=True)]
    )
    if level != "DEBUG":
        # httpx logs every request at INFO; keep stdout clean for output
        # meant to be piped (e.g. `lazy-kafka connectors` JSON).
        logging.getLogger("httpx").setLevel(logging.WARNING)


app = typer.Typer(rich_markup_mode="rich")

# Plugin CLIs are attached at import time: the shell imports this module
# whenever the user runs `lazy-kafka <subcommand>`, and each plugin contributes
# its own Typer sub-app.
load_builtin_plugins()
for _plugin in iter_plugins():
    if _plugin.cli_name is None:
        continue
    _sub_app = _plugin.build_cli()
    if _sub_app is None:
        continue
    app.add_typer(_sub_app, name=_plugin.cli_name)


def version_callback(value: bool) -> None:
    if value:
        print(f"LazyKafka CLI version: [green]{__version__}[/green]")
        raise typer.Exit()


@app.callback(invoke_without_command=True)
def global_options(
    ctx: typer.Context = None,  # type: ignore[assignment]  # ty: ignore[invalid-parameter-default]
    config_file: ConfigFileOption = None,
    profile: ProfileOption = None,
    verbose: Annotated[
        bool,
        typer.Option(
            "--verbose", "-v", help="Logging verbosity.", rich_help_panel="Options"
        ),
    ] = False,
    version: Annotated[
        bool | None,
        typer.Option(
            "--version",
            help="Show the version and exit.",
            callback=version_callback,
            is_eager=True,
        ),
    ] = None,
):
    """Browse Kafka in a TUI; run a sub-command for the CLI.

    Global options apply to the TUI and to every sub-command.
    """
    if ctx is not None and ctx.invoked_subcommand is None:
        if ctx.resilient_parsing:
            return
        from lazy_kafka.__main__ import run_tui

        # No CLI logging handlers here: they would pollute the TUI output.
        run_tui(load_config(ctx, config_file, profile))
        return

    if config_file is None:
        config_file = Configuration.default_config_file_path()
    # Configure app.
    if verbose:
        _set_up_logging(level="DEBUG")
    else:
        _set_up_logging()

    _LOGGER = logging.getLogger(__name__)
    _LOGGER.debug(
        "LazyKafka %s config_file=%r profile=%r verbose=%r",
        __version__,
        config_file,
        profile,
        verbose,
    )


@app.command()
def profiles(
    ctx: typer.Context,
    config_file: ConfigFileOption = None,
):
    """List configuration profiles; [b]*[/] marks the one that would be used."""
    config_file, profile = resolve_options(ctx, config_file)
    try:
        available, active = Configuration.profiles_info(config_file, profile)
    except (ConfigurationError, FileNotFoundError, tomllib.TOMLDecodeError) as exc:
        typer.secho(f"Configuration error: {exc}", err=True, fg="red")
        raise typer.Exit(code=1) from exc
    for name, info in available.items():
        marker = "*" if name == active else " "
        sources = ", ".join(info.sources) or "base values"
        typer.echo(f"{marker} {name}\t({sources})")
