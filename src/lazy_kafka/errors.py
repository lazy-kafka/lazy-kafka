"""Error reports: every unexpected exception is written to a file.

The user is shown a short message plus the report path (TUI notification or
stderr), so the problem can be analysed/reported without reproducing it.
"""

from __future__ import annotations

import importlib.metadata
import logging
import os
import platform
import sys
import tempfile
import traceback
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from lazy_kafka.config import state_file_path

if TYPE_CHECKING:
    from textual.app import App
    from textual.widget import Widget

_LOGGER = logging.getLogger(__name__)

# Oldest reports beyond this count are deleted when a new one is written.
MAX_ERROR_REPORTS = 50


def error_reports_dir() -> Path:
    """Directory holding the error reports (next to the state file)."""
    return state_file_path().parent / "errors"


def _version(package: str) -> str:
    try:
        return importlib.metadata.version(package)
    except importlib.metadata.PackageNotFoundError:
        return "unknown"


def _prune(directory: Path) -> None:
    reports = sorted(directory.glob("error-*.log"))
    for old in reports[:-MAX_ERROR_REPORTS]:
        old.unlink(missing_ok=True)


def write_error_report(error: BaseException, *, context: str = "") -> Path | None:
    """Write ``error``'s traceback and environment details to a new file.

    Never raises: this runs while handling another error. Falls back to the
    temp directory when the state directory isn't writable.

    Returns:
        Path of the written report, or None if nothing could be written.
    """
    now = datetime.now()
    lines = [
        f"lazy-kafka error report — {now.isoformat(timespec='seconds')}",
        f"context:    {context or '-'}",
        f"lazy-kafka: {_version('lazy-kafka')}",
        f"textual:    {_version('textual')}",
        f"python:     {platform.python_version()}",
        f"platform:   {platform.platform()}",
        f"command:    {' '.join(sys.argv)}",
        "",
        *traceback.format_exception(error),
    ]
    text = "\n".join(line.rstrip("\n") for line in lines) + "\n"
    name = f"error-{now:%Y%m%d-%H%M%S-%f}-{os.getpid()}.log"
    reports_dir = error_reports_dir()
    for directory in (reports_dir, Path(tempfile.gettempdir()) / "lazy-kafka-errors"):
        try:
            directory.mkdir(parents=True, exist_ok=True)
            path = directory / name
            path.write_text(text, encoding="utf-8")
        except OSError:
            continue
        try:
            _prune(directory)
        except OSError:
            pass
        return path
    return None


def describe(error: BaseException) -> str:
    """One-line ``Type: message`` description of ``error``."""
    return f"{type(error).__name__}: {error}" if str(error) else type(error).__name__


def notify_error(
    node: Widget | App[Any],
    error: BaseException,
    *,
    title: str = "Something went wrong",
) -> Path | None:
    """Handle a recoverable error in the TUI: report it, keep the app running.

    Writes an error report, logs the error (Logs screen) and shows the user a
    notification with the message and the report path.
    """
    path = write_error_report(error, context=title)
    _LOGGER.error("%s — report: %s", title, path, exc_info=error)
    where = f"Error report: {path}" if path else "Could not write an error report."
    node.notify(
        f"{describe(error)}\n{where}",
        title=title,
        severity="error",
        timeout=20,
        markup=False,
    )
    return path
