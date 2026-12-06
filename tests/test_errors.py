"""Tests for error reports."""

from __future__ import annotations

import os

from lazy_kafka.errors import MAX_ERROR_REPORTS, error_reports_dir, write_error_report


def _raise(error: Exception) -> Exception:
    try:
        raise error
    except Exception as caught:  # noqa: BLE001
        return caught


def test_report_contains_context_and_traceback() -> None:
    path = write_error_report(_raise(ValueError("boom")), context="loading topics")

    assert path is not None
    assert path.parent == error_reports_dir()
    text = path.read_text()
    assert "context:    loading topics" in text
    assert "Traceback (most recent call last)" in text
    assert "ValueError: boom" in text


def test_old_reports_are_pruned() -> None:
    directory = error_reports_dir()
    directory.mkdir(parents=True)
    for i in range(MAX_ERROR_REPORTS + 5):
        (directory / f"error-20000101-000000-{i:06d}-1.log").write_text("old")

    newest = write_error_report(_raise(ValueError("new")))

    reports = sorted(directory.glob("error-*.log"))
    assert len(reports) == MAX_ERROR_REPORTS
    assert newest in reports


def test_falls_back_to_temp_dir_when_state_dir_is_unwritable(
    tmp_path, monkeypatch
) -> None:
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("")
    monkeypatch.setenv("XDG_STATE_HOME", str(blocker))
    monkeypatch.setenv("TMPDIR", str(tmp_path / "tmp"))
    os.makedirs(tmp_path / "tmp")
    import tempfile

    monkeypatch.setattr(tempfile, "tempdir", None)

    path = write_error_report(_raise(ValueError("boom")))

    assert path is not None
    assert path.is_relative_to(tmp_path / "tmp")
    assert "ValueError: boom" in path.read_text()
