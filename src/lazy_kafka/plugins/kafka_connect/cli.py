"""Kafka Connect related CLI."""

from __future__ import annotations

import asyncio
import json
import logging

import typer

from lazy_kafka._cli_options import ConfigFileOption, ProfileOption, load_config
from lazy_kafka.connect import Connect, ConnectionRefusedError, ConnectorData

_LOGGER = logging.getLogger(__name__)

app = typer.Typer()


# NOTE: the status listing lives in the callback (with
# `invoke_without_command`) so that `lazy-kafka connectors` works bare,
# while leaving room for future sub-commands.
@app.callback(invoke_without_command=True)
def connectors(
    ctx: typer.Context,
    config_file: ConfigFileOption = None,
    profile: ProfileOption = None,
):
    """Print the status of all Kafka [b]connectors[/] as a JSON list.

    Each entry carries the same data as the connectors dashboard:
    name, state, worker_id and type.
    """
    if ctx.invoked_subcommand is not None:
        return
    cfg = load_config(ctx, config_file, profile)
    try:
        client = Connect(cfg.connect)
    except (ConnectionRefusedError, AssertionError) as exc:
        _LOGGER.error("Cannot connect: %s", exc)
        raise typer.Exit(code=1) from exc

    # `alist` returns the raw `/connectors?expand=status` payload; parse it
    # the same way the connectors dashboard does.
    response = asyncio.run(client.alist())
    connector_data = ConnectorData.from_response(response)
    typer.echo(
        json.dumps([data.to_dict() for data in connector_data.values()], indent=2)
    )
