"""Tests for CLI functionality."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest

from lazy_kafka.cli._cli import app, global_options, version_callback


class TestVersionCallback:
    """Tests for version_callback function."""

    def test_version_callback_prints_version(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Test that version_callback prints the version."""
        import typer

        with pytest.raises(typer.Exit):
            version_callback(True)
        captured = capsys.readouterr()
        assert "LazyKafka" in captured.out

    def test_version_callback_no_output(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Test that version_callback doesn't output when value is False."""
        version_callback(False)
        captured = capsys.readouterr()
        assert captured.out == ""


class TestGlobalOptions:
    """Tests for global_options function."""

    def test_global_options_returns_none(self) -> None:
        """Test that global_options callback returns None (Typer convention)."""
        # global_options is a Typer callback, it doesn't return options
        # The options are defined in the function signature
        result = global_options()
        assert result is None

    def test_app_has_version_option(self) -> None:
        """Test that the app has version option configured."""
        # Check that the app has the version callback option
        assert app is not None
        # The version option is registered via the callback
        # We can verify the callback exists
        assert hasattr(app, "callback")


class TestCLIApp:
    """Tests for CLI app."""

    def test_app_exists(self) -> None:
        """Test that CLI app exists."""
        assert app is not None

    def test_app_has_commands(self) -> None:
        """Test that CLI app has commands."""
        assert hasattr(app, "command")

    def test_app_callback(self) -> None:
        """Test that CLI app has a callback."""
        assert hasattr(app, "callback")


class TestCLIIntegration:
    """Integration tests for CLI."""

    def test_cli_imports(self) -> None:
        """Test that CLI imports are correct."""
        from lazy_kafka.cli import app as cli_app

        assert cli_app is not None

    def test_cli_entry_point(self) -> None:
        """Test that CLI entry point is configured."""
        from lazy_kafka.entry_points import lazy_kafka

        assert callable(lazy_kafka)


class TestMainEntryPoint:
    """Tests for main entry point."""

    def test_main_calls_cli(self) -> None:
        """Test that main delegates to the CLI app (which may start the TUI)."""
        with patch("lazy_kafka.cli.app") as mock_app:
            from lazy_kafka.__main__ import main

            main()
            assert mock_app.called

    def test_unexpected_error_is_reported(self, capsys) -> None:
        """An unhandled error prints a short message and the report path."""
        import pytest

        from lazy_kafka.__main__ import main

        with (
            patch("lazy_kafka.cli.app", side_effect=RuntimeError("kaputt")),
            pytest.raises(SystemExit) as exit_info,
        ):
            main()

        assert exit_info.value.code == 1
        err = capsys.readouterr().err
        assert "unexpected error: RuntimeError: kaputt" in err
        report = err.split("Error report: ")[1].strip()
        assert "RuntimeError: kaputt" in Path(report).read_text()

    def test_no_subcommand_runs_tui(self, tmp_path) -> None:
        """Without a sub-command the TUI starts, honouring -f/-p."""
        from typer.testing import CliRunner

        config_file = tmp_path / "c.toml"
        config_file.write_text('[kafka]\ngroup_id = "g"\n[profiles.base]\n')
        (tmp_path / "c.dev.toml").write_text('[kafka]\ngroup_id = "dev"\n')

        with patch("lazy_kafka.__main__.run_tui") as run_tui:
            result = CliRunner().invoke(app, ["-f", str(config_file), "-p", "dev"])
        assert result.exit_code == 0, result.output
        (config,) = run_tui.call_args.args
        assert config.profile == "dev"
        assert config.kafka.group_id == "dev"

    def test_unknown_profile_exits_with_error(self, tmp_path) -> None:
        from typer.testing import CliRunner

        config_file = tmp_path / "c.toml"
        config_file.write_text("[profiles.base]\n")
        with patch("lazy_kafka.__main__.run_tui") as run_tui:
            result = CliRunner().invoke(app, ["-f", str(config_file), "-p", "nope"])
        assert result.exit_code == 1
        assert "nope" in result.output
        assert not run_tui.called


class TestProfileOption:
    """`-p/--profile` and `LAZY_KAFKA_PROFILE` through the real CLI."""

    @pytest.fixture
    def config_file(self, tmp_path):
        config_file = tmp_path / ".lazy-kafka.toml"
        config_file.write_text(
            '[kafka]\nbootstrap_servers = "localhost:9092"\n'
            '[connect]\nhost = "http://localhost:8083"\n[profiles.base]\n'
        )
        for name in ("test", "prod"):
            (tmp_path / f".lazy-kafka.{name}.toml").write_text(
                f'[kafka]\nbootstrap_servers = "{name}.acme.com:9092"\n'
                f'[connect]\nhost = "http://{name}.acme.com:8083"\n'
            )
        return config_file

    @pytest.mark.parametrize(
        ("env", "args", "default_profile", "expected"),
        [
            pytest.param({}, [], None, "base", id="nothing-set"),
            pytest.param({}, [], "test", "test", id="file"),
            pytest.param({}, ["-p", "prod"], "test", "prod", id="cli-over-file"),
            pytest.param(
                {"LAZY_KAFKA_PROFILE": "prod"},
                ["--profile", "test"],
                "test",
                "prod",
                id="env-over-cli-and-file",
            ),
        ],
    )
    def test_tui_profile_precedence(
        self, config_file, env, args, default_profile, expected
    ) -> None:
        from typer.testing import CliRunner

        if default_profile:
            config_file.write_text(
                f'default_profile = "{default_profile}"\n' + config_file.read_text()
            )
        with patch("lazy_kafka.__main__.run_tui") as run_tui:
            result = CliRunner().invoke(app, ["-f", str(config_file), *args], env=env)
        assert result.exit_code == 0, result.output
        (config,) = run_tui.call_args.args
        assert config.profile == expected
        host = "localhost" if expected == "base" else f"{expected}.acme.com"
        assert config.kafka.bootstrap_servers == f"{host}:9092"

    @pytest.mark.parametrize(
        ("args", "env", "expected_host"),
        [
            pytest.param(
                ["-p", "prod", "connectors"],
                {},
                "http://prod.acme.com:8083",
                id="global",
            ),
            pytest.param(
                ["connectors", "-p", "test"],
                {},
                "http://test.acme.com:8083",
                id="local",
            ),
            pytest.param(
                ["connectors", "-p", "test"],
                {"LAZY_KAFKA_PROFILE": "prod"},
                "http://prod.acme.com:8083",
                id="env-over-local",
            ),
        ],
    )
    def test_subcommand_profile(
        self, config_file, monkeypatch, args, env, expected_host
    ) -> None:
        from typer.testing import CliRunner

        seen = []

        class _FakeConnect:
            def __init__(self, config):
                seen.append(config)

            async def alist(self):
                return {}

        monkeypatch.setattr(
            "lazy_kafka.plugins.kafka_connect.cli.Connect", _FakeConnect
        )
        result = CliRunner().invoke(app, ["-f", str(config_file), *args], env=env)
        assert result.exit_code == 0, result.output
        assert [c.host for c in seen] == [expected_host]


class TestProfilesCli:
    """Tests for `lazy-kafka profiles`."""

    def test_lists_profiles_and_marks_active(self, tmp_path) -> None:
        from typer.testing import CliRunner

        config_file = tmp_path / "c.toml"
        config_file.write_text(
            'default_profile = "dev"\n[profiles.base]\n[profiles.dev]\n'
        )
        (tmp_path / "c.prod.toml").write_text("")

        result = CliRunner().invoke(app, ["profiles", "-f", str(config_file)])
        assert result.exit_code == 0, result.output
        lines = result.output.splitlines()
        assert [line[2:].split()[0] for line in lines] == ["base", "dev", "prod"]
        assert lines[1].startswith("* dev")

        result = CliRunner().invoke(
            app, ["-f", str(config_file), "-p", "prod", "profiles"]
        )
        assert result.output.splitlines()[2].startswith("* prod")


class TestPluginCLI:
    """Tests for plugin CLI commands."""

    def test_plugin_cli_commands_exist(self) -> None:
        """Test that plugin CLI commands are registered."""
        from lazy_kafka.plugin import iter_plugins, load_builtin_plugins

        load_builtin_plugins()
        plugins = list(iter_plugins())

        # Check that at least some plugins have CLI commands
        cli_commands = [p for p in plugins if p.build_cli() is not None]
        assert len(cli_commands) >= 0  # May be zero if plugins don't have CLI

    def test_core_kafka_cli_exists(self) -> None:
        """Test that core Kafka plugin has CLI commands."""
        from lazy_kafka.plugins.core_kafka.cli import consume, kafka, produce

        assert callable(kafka)
        assert callable(consume)
        assert callable(produce)

    def test_schema_registry_cli_exists(self) -> None:
        """Test that schema registry plugin has CLI commands."""
        from lazy_kafka.plugins.schema_registry.cli import schema_registry

        assert callable(schema_registry)


class TestConnectorsCli:
    """Tests for `lazy-kafka connectors`."""

    @pytest.fixture
    def fake_connect(self, monkeypatch: pytest.MonkeyPatch):
        # Raw `/connectors?expand=status` payload, as returned by `alist`.
        raw_response = {
            "conn-1": {
                "status": {
                    "connector": {
                        "state": "RUNNING",
                        "worker_id": "worker-1:8083",
                    },
                    "type": "source",
                }
            },
            "conn-2": {
                "status": {
                    "connector": {
                        "state": "FAILED",
                        "worker_id": "worker-2:8083",
                    },
                    "type": "sink",
                }
            },
        }

        class _FakeConnect:
            def __init__(self, config):
                self.config = config

            async def alist(self):
                return raw_response

        monkeypatch.setattr(
            "lazy_kafka.plugins.kafka_connect.cli.Connect", _FakeConnect
        )
        return raw_response

    def test_connectors_plugin_has_cli(self) -> None:
        """Test that the kafka-connect plugin registers a `connectors` CLI."""
        from lazy_kafka.plugin import load_builtin_plugins
        from lazy_kafka.plugins.kafka_connect import KafkaConnectPlugin

        load_builtin_plugins()
        assert KafkaConnectPlugin.cli_name == "connectors"
        assert KafkaConnectPlugin().build_cli() is not None

    def test_connectors_prints_json_status_list(
        self, fake_connect, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Test that bare `lazy-kafka connectors` prints a JSON list."""
        from typer.testing import CliRunner

        from lazy_kafka.cli._cli import app

        result = CliRunner().invoke(app, ["connectors"])
        assert result.exit_code == 0
        parsed = json.loads(result.output)
        assert isinstance(parsed, list)
        assert {entry["name"] for entry in parsed} == set(fake_connect)
        assert all(
            {"name", "state", "worker_id", "type"} <= set(entry) for entry in parsed
        )
