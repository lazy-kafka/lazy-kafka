"""Schema Registry related CLI."""

from __future__ import annotations

import asyncio
import logging
from typing import Annotated

import rich.progress
import typer

from lazy_kafka import registry
from lazy_kafka._cli_options import ConfigFileOption, ProfileOption, load_config

_LOGGER = logging.getLogger(__name__)

CONSOLE = rich.console.Console(log_path=False)

app = typer.Typer()


@app.callback()
def schema_registry():
    """Interact with [b]Schema Registry[/]."""


# NOTE: commands repeat the -f/-p options so they can be given after the
# sub-command too; when omitted, the global `lazy-kafka -f/-p` values apply.
@app.command(
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True}
)
def create(
    ctx: typer.Context,
    subject: Annotated[str, typer.Argument(help="subject name", show_default=False)],
    schema: Annotated[str, typer.Argument(help="schema string", show_default=False)],
    # TODO: somehow resuse registry.NewSubject to create args/options
    schema_type: Annotated[
        registry.SchemaTypes,
        typer.Argument(
            help="schema format",
            show_default=True,
        ),
    ] = registry.SchemaTypes.JSON,
    config_file: ConfigFileOption = None,
    profile: ProfileOption = None,
):
    """Submit a new schema  ([i]`subject`[/]).

    If the schema already exists, a "latest" version is going to be registered.
    """
    cfg = load_config(ctx, config_file, profile)
    client = registry.SchemaRegistry(cfg.registry)
    typer.prompt("Provide the schema version (int). Press enter to use 'latest'.")

    async def _subject_create():
        await client.asubjects_create(
            subject=registry.Subject(subject),
            data=registry.SubjectNew(schema=schema, schemaType=schema_type),
        )

    _loop = asyncio.get_event_loop()
    _loop.run_in_executor(None, _subject_create)
