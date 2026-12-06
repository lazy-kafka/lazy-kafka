"""CLI options shared by the main CLI and plugin sub-commands.

Kept outside `lazy_kafka.cli`, which imports the plugin CLIs at import time.
"""

from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Annotated

import typer

from lazy_kafka.config import Configuration, ConfigurationError

_PANEL = "[i][green]Customization and Utils[/]"

ConfigFileOption = Annotated[
    Path | None,
    typer.Option(
        "--config-file",
        "-f",
        help="Path to lazy-kafka config file.",
        rich_help_panel=_PANEL,
    ),
]

ProfileOption = Annotated[
    str | None,
    typer.Option(
        "--profile",
        "-p",
        help=(
            "Configuration profile to use. Overridden by $LAZY_KAFKA_PROFILE."
            " Defaults to `default_profile` from the config file, then the last"
            " used profile, then `base`."
        ),
        rich_help_panel=_PANEL,
    ),
]


def _root_params(ctx: typer.Context | None) -> dict:
    return ctx.find_root().params if ctx is not None else {}


def resolve_options(
    ctx: typer.Context | None,
    config_file: Path | None = None,
    profile: str | None = None,
) -> tuple[Path | None, str | None]:
    """Command-level options win over the global (`lazy-kafka -f/-p`) ones."""
    root = _root_params(ctx)
    return config_file or root.get("config_file"), profile or root.get("profile")


def load_config(
    ctx: typer.Context | None,
    config_file: Path | None = None,
    profile: str | None = None,
) -> Configuration:
    """Load the configuration for a command, exiting with a message on errors."""
    config_file, profile = resolve_options(ctx, config_file, profile)
    try:
        return Configuration.load(config_file, profile)
    except (ConfigurationError, FileNotFoundError, tomllib.TOMLDecodeError) as exc:
        typer.secho(f"Configuration error: {exc}", err=True, fg="red")
        raise typer.Exit(code=1) from exc
