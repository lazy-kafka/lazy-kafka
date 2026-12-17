"""Tests for configuration management."""

from __future__ import annotations

from pathlib import Path

import pytest

from lazy_kafka.config import (
    Configuration,
    ConfigurationError,
    ConnectConfiguration,
    KafkaConfiguration,
    RegistryConfiguration,
    save_last_profile,
)


class TestKafkaConfiguration:
    """Tests for KafkaConfiguration."""

    def test_default_values(self) -> None:
        """Test that default values are set correctly."""
        config = KafkaConfiguration()
        assert config.bootstrap_servers == "localhost:9092"
        assert config.group_id == "my-work-group"
        assert config.auto_offset_reset == "earliest"
        assert config.security_protocol == "plaintext"
        assert config.enable_auto_commit == "false"
        assert config.sasl_username == ""
        assert config.sasl_password == ""
        assert config.sasl_mechanism == ""

    def test_custom_values(self) -> None:
        """Test that custom values can be set."""
        config = KafkaConfiguration(
            bootstrap_servers="custom:9092",
            group_id="custom-group",
            auto_offset_reset="latest",
        )
        assert config.bootstrap_servers == "custom:9092"
        assert config.group_id == "custom-group"
        assert config.auto_offset_reset == "latest"

    def test_to_config_librdkafka(self) -> None:
        """Test conversion to librdkafka format."""
        config = KafkaConfiguration(
            bootstrap_servers="localhost:9092",
            group_id="test-group",
            auto_offset_reset="earliest",
        )
        result = config.to_config(flavor="librdkafka")
        assert result["bootstrap.servers"] == "localhost:9092"
        assert result["group.id"] == "test-group"
        assert result["auto.offset.reset"] == "earliest"

    def test_to_config_confluent(self) -> None:
        """Test conversion to confluent format."""
        config = KafkaConfiguration(
            bootstrap_servers="localhost:9092",
            group_id="test-group",
        )
        result = config.to_config(flavor="confluent")
        assert result["bootstrap.servers"] == "localhost:9092"
        assert result["group.id"] == "test-group"

    def test_to_config_empty_sasl_mechanism(self) -> None:
        """Test that empty sasl_mechanism is removed from config."""
        config = KafkaConfiguration(sasl_mechanism="")
        result = config.to_config(flavor="librdkafka")
        assert "sasl.mechanism" not in result

    def test_to_config_invalid_flavor(self) -> None:
        """Test that invalid flavor raises ValueError."""
        config = KafkaConfiguration()
        with pytest.raises(ValueError, match="Unsupported configuration flavor"):
            config.to_config(flavor="invalid")

    def test_frozen_dataclass(self) -> None:
        """Test that KafkaConfiguration is immutable."""
        config = KafkaConfiguration()
        with pytest.raises(AttributeError):
            config.bootstrap_servers = "new-value"  # type: ignore[attr-defined]  # ty: ignore[invalid-assignment]


class TestRegistryConfiguration:
    """Tests for RegistryConfiguration."""

    def test_default_values(self) -> None:
        """Test that default values are set correctly."""
        config = RegistryConfiguration()
        assert config.host == "http://localhost:8081"
        assert config.username is None
        assert config.password is None

    def test_custom_values(self) -> None:
        """Test that custom values can be set."""
        config = RegistryConfiguration(
            host="http://custom:8081",
            username="user",
            password="pass",
        )
        assert config.host == "http://custom:8081"
        assert config.username == "user"
        assert config.password == "pass"

    def test_to_config_librdkafka(self) -> None:
        """Test conversion to librdkafka format."""
        config = RegistryConfiguration(
            host="http://localhost:8081",
            username="user",
            password="pass",
        )
        result = config.to_config(flavor="librdkafka")
        assert result["url"] == "http://localhost:8081"
        assert result["basic.auth.user.info"] == "user:pass"

    def test_to_config_without_auth(self) -> None:
        """Test conversion without authentication."""
        config = RegistryConfiguration(host="http://localhost:8081")
        result = config.to_config(flavor="librdkafka")
        assert result["url"] == "http://localhost:8081"
        assert result["basic.auth.user.info"] == ":"


class TestConnectConfiguration:
    """Tests for ConnectConfiguration."""

    def test_default_values(self) -> None:
        """Test that default values are set correctly."""
        config = ConnectConfiguration()
        assert config.host == "http://localhost:8083"
        assert config.username is None
        assert config.password is None

    def test_custom_values(self) -> None:
        """Test that custom values can be set."""
        config = ConnectConfiguration(
            host="http://custom:8083",
            username="user",
            password="pass",
        )
        assert config.host == "http://custom:8083"
        assert config.username == "user"
        assert config.password == "pass"


class TestConfiguration:
    """Tests for Configuration."""

    def test_default_values(self) -> None:
        """Test that default values are set correctly."""
        config = Configuration()
        assert isinstance(config.kafka, KafkaConfiguration)
        assert isinstance(config.registry, RegistryConfiguration)
        assert isinstance(config.connect, ConnectConfiguration)
        assert config.request_time_out == 1000
        assert config.log_level == "INFO"
        assert config.dev_mode is False

    def test_custom_nested_configs(self) -> None:
        """Test that custom nested configurations are properly converted."""
        config = Configuration(
            kafka={"bootstrap_servers": "custom:9092"},  # ty: ignore[invalid-argument-type]
            registry={"host": "http://custom:8081"},  # ty: ignore[invalid-argument-type]
            connect={"host": "http://custom:8083"},  # ty: ignore[invalid-argument-type]
        )
        assert isinstance(config.kafka, KafkaConfiguration)
        assert config.kafka.bootstrap_servers == "custom:9092"
        assert isinstance(config.registry, RegistryConfiguration)
        assert config.registry.host == "http://custom:8081"
        assert isinstance(config.connect, ConnectConfiguration)
        assert config.connect.host == "http://custom:8083"

    def test_from_toml(self, temp_config_file: Path) -> None:
        """Test loading configuration from TOML file."""
        config = Configuration.from_toml(temp_config_file)
        assert config.kafka.bootstrap_servers == "localhost:9092"
        assert config.kafka.group_id == "test-group"
        assert config.registry.host == "http://localhost:8081"
        assert config.connect.host == "http://localhost:8083"

    def test_from_json(self, temp_json_config: Path) -> None:
        """Test loading configuration from JSON file."""
        config = Configuration.from_json(temp_json_config)
        assert config.kafka.bootstrap_servers == "localhost:9092"
        assert config.kafka.group_id == "test-group"
        assert config.registry.host == "http://localhost:8081"
        assert config.connect.host == "http://localhost:8083"

    def test_from_file_invalid_path(self) -> None:
        """Test that loading from non-existent file raises FileNotFoundError."""
        with pytest.raises(FileNotFoundError):
            Configuration.from_toml(Path("/nonexistent/path/config.toml"))

    def test_default_config_file_path(self) -> None:
        """Test the default configuration file path."""
        path = Configuration.default_config_file_path()
        assert path == Path.home() / ".config" / ".lazy-kafka.toml"

    def test_load_no_file(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Test loading the user config when the default file doesn't exist."""

        def mock_default_path() -> Path:
            return Path("/nonexistent/path/config.toml")

        monkeypatch.setattr(
            Configuration, "default_config_file_path", mock_default_path
        )
        config = Configuration.load()
        assert config == Configuration()
        with pytest.raises(ConfigurationError, match="dev"):
            Configuration.load(profile="dev")

    def test_post_init_converts_dicts(self) -> None:
        """Test that dicts are converted to proper dataclass instances in __post_init__."""
        config = Configuration(
            kafka={  # ty: ignore[invalid-argument-type]
                "bootstrap_servers": "test:9092",
                "group_id": "test-group",
            },
            registry={"host": "http://test:8081"},  # ty: ignore[invalid-argument-type]
            connect={"host": "http://test:8083"},  # ty: ignore[invalid-argument-type]
        )
        assert isinstance(config.kafka, KafkaConfiguration)
        assert isinstance(config.registry, RegistryConfiguration)
        assert isinstance(config.connect, ConnectConfiguration)
        assert config.kafka.bootstrap_servers == "test:9092"
        assert config.registry.host == "http://test:8081"
        assert config.connect.host == "http://test:8083"


class TestConfigurationImmutability:
    """Tests for configuration immutability."""

    def test_configuration_is_frozen(self) -> None:
        """Test that Configuration is immutable."""
        config = Configuration()
        with pytest.raises(AttributeError):
            config.kafka = KafkaConfiguration()  # type: ignore[attr-defined]  # ty: ignore[invalid-assignment]

    def test_nested_configs_are_frozen(self) -> None:
        """Test that nested configurations are immutable."""
        config = Configuration()
        with pytest.raises(AttributeError):
            config.kafka.bootstrap_servers = "new-value"  # type: ignore[attr-defined]  # ty: ignore[invalid-assignment]


BASE_TOML = """
log_level = "INFO"

[kafka]
bootstrap_servers = "base:9092"
group_id = "base-group"

[registry]
host = "http://base:8081"

[profiles.base]

[profiles.dev.kafka]
bootstrap_servers = "dev:9092"

[profiles.prod]
log_level = "WARNING"
registry = { host = "http://prod:8081" }
"""


@pytest.fixture
def profiled_config(tmp_path: Path) -> Path:
    path = tmp_path / "lazy-kafka.toml"
    path.write_text(BASE_TOML)
    return path


class TestProfiles:
    """Tests for configuration profiles."""

    def test_base_profile_uses_top_level_values(self, profiled_config: Path) -> None:
        config = Configuration.from_toml(profiled_config)
        assert config.profile == "base"
        assert config.kafka.bootstrap_servers == "base:9092"
        assert config.log_level == "INFO"

    def test_inline_profile_deep_merges_over_base(self, profiled_config: Path) -> None:
        dev = Configuration.from_toml(profiled_config, profile="dev")
        assert dev.profile == "dev"
        assert dev.kafka.bootstrap_servers == "dev:9092"
        assert dev.kafka.group_id == "base-group"
        assert dev.registry.host == "http://base:8081"

        prod = Configuration.from_toml(profiled_config, profile="prod")
        assert prod.log_level == "WARNING"
        assert prod.registry.host == "http://prod:8081"
        assert prod.kafka.bootstrap_servers == "base:9092"

    def test_sidecar_profile_file(self, profiled_config: Path) -> None:
        (profiled_config.parent / "lazy-kafka.staging.toml").write_text(
            '[kafka]\ngroup_id = "staging-group"\n'
        )
        # Same profile inline and as a file: the file is applied last.
        (profiled_config.parent / "lazy-kafka.dev.toml").write_text(
            '[kafka]\nbootstrap_servers = "dev-file:9092"\ngroup_id = "dev-group"\n'
        )
        staging = Configuration.from_toml(profiled_config, profile="staging")
        assert staging.kafka.group_id == "staging-group"
        assert staging.kafka.bootstrap_servers == "base:9092"

        dev = Configuration.from_toml(profiled_config, profile="dev")
        assert dev.kafka.bootstrap_servers == "dev-file:9092"
        assert dev.kafka.group_id == "dev-group"

        profiles, _ = Configuration.profiles_info(profiled_config)
        assert set(profiles) == {"base", "dev", "prod", "staging"}
        assert profiles["dev"].sources == (
            "inline",
            str(profiled_config.parent / "lazy-kafka.dev.toml"),
        )

    def test_sidecar_cannot_define_profiles(self, profiled_config: Path) -> None:
        (profiled_config.parent / "lazy-kafka.x.toml").write_text("[profiles.y]\n")
        with pytest.raises(ConfigurationError, match="profiles"):
            Configuration.from_toml(profiled_config)

    def test_unknown_profile_lists_available(self, profiled_config: Path) -> None:
        with pytest.raises(ConfigurationError, match="base, dev, prod"):
            Configuration.from_toml(profiled_config, profile="nope")

    def test_legacy_file_without_profiles(self, temp_config_file: Path) -> None:
        config = Configuration.from_toml(temp_config_file)
        assert config.profile == "base"
        assert config.kafka.group_id == "test-group"

    def test_load_remembers_last_profile(self, profiled_config: Path) -> None:
        assert Configuration.load(profiled_config).profile == "base"
        assert Configuration.load(profiled_config, "prod").profile == "prod"
        assert Configuration.load(profiled_config).profile == "prod"
        # A remembered profile that no longer exists falls back to base.
        save_last_profile(profiled_config, "gone")
        assert Configuration.load(profiled_config).profile == "base"


BASE_KAFKA = """
[kafka]
bootstrap_servers = "localhost:9092"
group_id = "shared-group"
"""


@pytest.fixture(params=["single-file", "multi-file"])
def layout(request: pytest.FixtureRequest, tmp_path: Path) -> Path:
    """The same base/test/prod profiles, inline in one file or as sidecar files."""
    config_file = tmp_path / ".lazy-kafka.toml"
    if request.param == "single-file":
        config_file.write_text(
            BASE_KAFKA
            + "[profiles.base]\n"
            + '[profiles.test.kafka]\nbootstrap_servers = "test.acme.com:9092"\n'
            + '[profiles.prod.kafka]\nbootstrap_servers = "prod.acme.com:9092"\n'
        )
    else:
        config_file.write_text(BASE_KAFKA + "[profiles.base]\n")
        for name in ("test", "prod"):
            (tmp_path / f".lazy-kafka.{name}.toml").write_text(
                f'[kafka]\nbootstrap_servers = "{name}.acme.com:9092"\n'
            )
    return config_file


class TestProfileResolution:
    """Profile values and selection, independent of where profiles are defined."""

    @pytest.mark.parametrize(
        ("profile", "bootstrap_servers"),
        [
            ("base", "localhost:9092"),
            ("test", "test.acme.com:9092"),
            ("prod", "prod.acme.com:9092"),
        ],
    )
    def test_profile_values(
        self, layout: Path, profile: str, bootstrap_servers: str
    ) -> None:
        config = Configuration.from_toml(layout, profile=profile)
        assert config.profile == profile
        assert config.kafka.bootstrap_servers == bootstrap_servers
        # Keys the profile does not set keep their base value.
        assert config.kafka.group_id == "shared-group"

    def test_lists_all_profiles(self, layout: Path) -> None:
        profiles, _ = Configuration.profiles_info(layout)
        assert set(profiles) == {"base", "test", "prod"}

    @pytest.mark.parametrize(
        ("env", "cli", "default_profile", "remembered", "expected"),
        [
            pytest.param("prod", "test", "test", "test", "prod", id="env-wins"),
            pytest.param(None, "prod", "test", "test", "prod", id="cli-over-file"),
            pytest.param(None, None, "prod", "test", "prod", id="file-over-last"),
            pytest.param(None, None, None, "prod", "prod", id="last-over-base"),
            pytest.param(None, None, None, None, "base", id="base-fallback"),
        ],
    )
    def test_precedence(
        self,
        layout: Path,
        monkeypatch: pytest.MonkeyPatch,
        env: str | None,
        cli: str | None,
        default_profile: str | None,
        remembered: str | None,
        expected: str,
    ) -> None:
        if env:
            monkeypatch.setenv("LAZY_KAFKA_PROFILE", env)
        if default_profile:
            layout.write_text(
                f'default_profile = "{default_profile}"\n' + layout.read_text()
            )
        if remembered:
            save_last_profile(layout, remembered)

        config = Configuration.load(layout, cli)
        assert config.profile == expected
        assert config.kafka.bootstrap_servers.startswith(
            "localhost" if expected == "base" else expected
        )
        assert Configuration.profiles_info(layout, cli)[1] == expected

    def test_unknown_env_profile(
        self, layout: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LAZY_KAFKA_PROFILE", "nope")
        with pytest.raises(ConfigurationError, match="nope"):
            Configuration.load(layout, "test")

    def test_with_profile_ignores_env_and_remembers(
        self, layout: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An interactive switch is explicit: the env var must not override it."""
        from lazy_kafka.config import load_last_profile

        monkeypatch.setenv("LAZY_KAFKA_PROFILE", "prod")
        config = Configuration.from_toml(layout).with_profile("test")
        assert config.profile == "test"
        assert config.kafka.bootstrap_servers == "test.acme.com:9092"
        assert load_last_profile(layout) == "test"
        with pytest.raises(ConfigurationError, match="nope"):
            config.with_profile("nope")
