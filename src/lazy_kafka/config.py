"""Handle configuration."""

from __future__ import annotations

import json
import logging
import os
import tomllib
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from _typeshed import SupportsRead

_LOGGER = logging.getLogger(__name__)

BASE_PROFILE = "base"
# Environment variable selecting the profile; overrides an explicit profile.
PROFILE_ENV_VAR = "LAZY_KAFKA_PROFILE"
# Top-level keys that drive profile selection and are not configuration values.
_PROFILE_KEYS = ("profiles", "default_profile")


class ConfigurationError(ValueError):
    """Invalid configuration file or profile selection."""


@dataclass(frozen=True)
class Profile:
    """A named set of overrides applied on top of the base configuration.

    Attributes:
        name: Profile name, e.g. ``dev``.
        overrides: Values deep-merged over the base configuration.
        sources: Where the profile is defined: ``"inline"`` for a
            ``[profiles.<name>]`` table and/or sidecar file paths.
    """

    name: str
    overrides: Mapping[str, Any] = field(default_factory=dict)
    sources: tuple[str, ...] = ()


def deep_merge(base: Mapping[str, Any], override: Mapping[str, Any]) -> dict[str, Any]:
    """Recursively merge ``override`` into ``base``; tables merge, values replace."""
    merged = dict(base)
    for key, value in override.items():
        current = merged.get(key)
        if isinstance(value, Mapping) and isinstance(current, Mapping):
            merged[key] = deep_merge(current, value)
        else:
            merged[key] = value
    return merged


def sidecar_profile_files(file_path: Path) -> dict[str, Path]:
    """Find profile files next to ``file_path`` (``<stem>.<profile><suffix>``)."""
    prefix, suffix = f"{file_path.stem}.", file_path.suffix
    try:
        candidates = list(file_path.parent.iterdir())
    except OSError:
        return {}
    found = {}
    for candidate in candidates:
        name = candidate.name
        if not (name.startswith(prefix) and name.endswith(suffix)):
            continue
        profile = name[len(prefix) : len(name) - len(suffix)]
        if profile and "." not in profile and candidate.is_file():
            found[profile] = candidate
    return dict(sorted(found.items()))


def read_profiles(
    raw: Mapping[str, Any],
    file_path: Path,
    file_reader: Callable[[SupportsRead], Any] = tomllib.load,
    **open_kwargs: Any,
) -> tuple[dict[str, Any], dict[str, Profile], str | None]:
    """Split a raw config into base values, profiles and ``default_profile``.

    Profiles come from ``[profiles.<name>]`` tables and from sidecar files
    named ``<config stem>.<name><suffix>``. When both define the same profile
    the sidecar file is applied after the inline table. The ``base`` profile
    is always available.
    """
    if not open_kwargs and file_reader is tomllib.load:
        open_kwargs = {"mode": "rb"}
    base = {k: v for k, v in raw.items() if k not in _PROFILE_KEYS}
    for reserved in ("profile", "_file"):
        if reserved in base:
            raise ConfigurationError(
                f"{file_path}: '{reserved}' is a reserved key"
                + (", use 'default_profile' instead." if reserved == "profile" else ".")
            )

    inline = raw.get("profiles", {})
    if not isinstance(inline, Mapping) or not all(
        isinstance(v, Mapping) for v in inline.values()
    ):
        raise ConfigurationError(
            f"{file_path}: 'profiles' must only contain [profiles.<name>] tables."
        )
    if BASE_PROFILE not in inline:
        _LOGGER.debug("%s has no [profiles.%s] table.", file_path, BASE_PROFILE)

    profiles: dict[str, Profile] = {BASE_PROFILE: Profile(BASE_PROFILE)}
    for name, overrides in inline.items():
        profiles[name] = Profile(name, dict(overrides), ("inline",))

    for name, sidecar in sidecar_profile_files(file_path).items():
        with open(sidecar, **open_kwargs) as _f:
            overrides = file_reader(_f)
        if bad := [k for k in _PROFILE_KEYS if k in overrides]:
            raise ConfigurationError(
                f"{sidecar}: profile files cannot define {', '.join(bad)}."
            )
        existing = profiles.get(name, Profile(name))
        profiles[name] = Profile(
            name,
            deep_merge(existing.overrides, overrides),
            (*existing.sources, str(sidecar)),
        )

    default_profile = raw.get("default_profile")
    if default_profile is not None and not isinstance(default_profile, str):
        raise ConfigurationError(f"{file_path}: 'default_profile' must be a string.")
    return base, profiles, default_profile


def resolve_profile_name(
    profiles: Mapping[str, Profile],
    requested: str | None = None,
    default_profile: str | None = None,
    remembered: str | None = None,
) -> str:
    """Pick the active profile.

    Precedence: explicitly ``requested`` > ``default_profile`` from the config
    file > ``remembered`` last used profile > ``base``.
    """
    for origin, name in (("Profile", requested), ("default_profile", default_profile)):
        if name is None:
            continue
        if name not in profiles:
            raise ConfigurationError(
                f"{origin} {name!r} is not defined. "
                f"Available profiles: {', '.join(profiles)}."
            )
        return name
    if remembered is not None and remembered in profiles:
        return remembered
    if remembered is not None:
        _LOGGER.debug("Last used profile %r no longer exists.", remembered)
    return BASE_PROFILE


def requested_profile(profile: str | None = None) -> str | None:
    """Apply `PROFILE_ENV_VAR`, which takes precedence over ``profile``."""
    return os.environ.get(PROFILE_ENV_VAR) or profile


def state_file_path() -> Path:
    """File that remembers the last used profile per config file."""
    state_home = os.environ.get("XDG_STATE_HOME") or Path.home() / ".local" / "state"
    return Path(state_home) / "lazy-kafka" / "state.json"


def _state_key(config_file: Path) -> str:
    return str(config_file.expanduser().resolve())


def _read_state() -> dict[str, Any]:
    try:
        state = json.loads(state_file_path().read_text())
    except (OSError, ValueError):
        return {}
    return state if isinstance(state, dict) else {}


def load_last_profile(config_file: Path) -> str | None:
    """Return the last profile used with ``config_file``, if any."""
    last = _read_state().get("last_profiles", {})
    profile = last.get(_state_key(config_file)) if isinstance(last, dict) else None
    return profile if isinstance(profile, str) else None


def save_last_profile(config_file: Path, profile: str) -> None:
    """Remember ``profile`` as the last one used with ``config_file``."""
    state = _read_state()
    last = state.get("last_profiles")
    if not isinstance(last, dict):
        last = state["last_profiles"] = {}
    last[_state_key(config_file)] = profile
    path = state_file_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(state, indent=2))
    except OSError as exc:
        _LOGGER.debug("Cannot save last used profile to %s", path, exc_info=exc)


@dataclass(frozen=True)
class KafkaConfiguration:
    """Kafka Consumer/Producer configuration.

    Attributes:
        Configurations are mapped from [librdkafka](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md),
        with the convention, that `.` (dot) are mapped to `_` underscores. Use `to_config` method to dump it
        into raw format.
    """

    bootstrap_servers: str = "localhost:9092"
    group_id: str = "my-work-group"
    auto_offset_reset: str = "earliest"
    security_protocol: str = "plaintext"
    enable_auto_commit: str = "false"
    sasl_username: str = ""
    sasl_password: str = ""
    sasl_mechanism: str = ""
    logger: logging.Handler | None = None
    # Note: log_queue has to go together with the logger param, so spotaneous logging from
    #   (non-python) threads is avoided.
    log_queue: bool = True

    def to_config(self, flavor: str = "librdkafka") -> dict[str, Any]:
        match flavor:
            case "librdkafka" | "confluent":
                config = self.__dict__
                # in confluent-kafka 2.5.0 it seems to be necessary to remove
                # sasl.mechanism if it is not used
                if config.get("sasl_mechanism") == "":
                    config.pop("sasl_mechanism", None)
                config = {k.replace("_", "."): v for k, v in config.items()}
            case _:
                raise ValueError("Unsupported configuration flavor.")
        return config


@dataclass(frozen=True)
class ConnectConfiguration:
    """Kafka Connect REST API endpoint configuration."""

    host: str = "http://localhost:8083"
    username: str | None = None
    password: str | None = None


@dataclass(frozen=True)
class RegistryConfiguration:
    """Schema Registry REST API endpoint configuration."""

    host: str = "http://localhost:8081"
    username: str | None = None
    password: str | None = None

    def to_config(self, flavor: str = "librdkafka") -> dict[str, str]:
        match flavor:
            case "librdkafka" | "confluent":
                username = self.username or ""
                password = self.password or ""
                return {
                    "url": self.host,
                    "basic.auth.user.info": f"{username}:{password}",
                }
            case _:
                raise ValueError("Unsupported configuration flavor.")


# TODO: @from_file(Path.home() / ".lazy-kafka.toml")
@dataclass(frozen=True)
class Configuration:
    """Lazy-kafka configuration."""

    kafka: KafkaConfiguration = field(default_factory=KafkaConfiguration)
    registry: RegistryConfiguration = field(default_factory=RegistryConfiguration)
    connect: ConnectConfiguration = field(default_factory=ConnectConfiguration)
    request_time_out: int = 1000
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    # Maximum number of log entries to keep in memory for the logs widget
    max_log_entries: int = 1000
    # Run the app in development mode: logging, log-formatting etc.
    dev_mode: bool = False
    # Name of the active profile (see `Configuration.load`).
    profile: str = BASE_PROFILE
    _file: Path = Path(__file__).parent / "default_config.toml"

    def __post_init__(self):
        if not isinstance(self.kafka, KafkaConfiguration):
            object.__setattr__(self, "kafka", KafkaConfiguration(**self.kafka))

        if not isinstance(self.connect, ConnectConfiguration):
            object.__setattr__(self, "connect", ConnectConfiguration(**self.connect))

        if not isinstance(self.registry, RegistryConfiguration):
            object.__setattr__(self, "registry", RegistryConfiguration(**self.registry))

        # Validate log_level
        valid_log_levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
        if self.log_level not in valid_log_levels:
            _LOGGER.warning(
                "Invalid log_level '%s' in configuration, using 'INFO' as fallback",
                self.log_level,
            )
            object.__setattr__(self, "log_level", "INFO")

        # Validate max_log_entries - must be positive
        if self.max_log_entries < 1:
            _LOGGER.warning(
                "Invalid max_log_entries %d in configuration, using 1000 as fallback",
                self.max_log_entries,
            )
            object.__setattr__(self, "max_log_entries", 1000)

    @classmethod
    def from_file(
        cls,
        file_path: Path,
        file_reader: Callable[[SupportsRead], Any],
        *,
        profile: str | None = None,
        remembered_profile: str | None = None,
        **kwargs: Any,
    ):
        """Load ``file_path`` and apply the selected profile.

        See `resolve_profile_name` for how the profile is picked.
        """
        with open(file_path, **kwargs) as _f:
            raw = file_reader(_f)
        base, profiles, default_profile = read_profiles(
            raw, file_path, file_reader, **kwargs
        )
        name = resolve_profile_name(
            profiles, profile, default_profile, remembered_profile
        )
        config = deep_merge(base, profiles[name].overrides)
        return cls(**config, profile=name, _file=file_path)

    @classmethod
    def from_toml(cls, file_path: Path, **kwargs: Any):
        return cls.from_file(file_path, tomllib.load, mode="rb", **kwargs)

    @classmethod
    def from_json(cls, file_path: Path, **kwargs: Any):
        return cls.from_file(file_path, json.load, **kwargs)

    @classmethod
    def default_config_file_path(cls):
        _p = Path.home() / ".config" / ".lazy-kafka.toml"
        _LOGGER.debug("Configfile path: %s", _p)
        return _p

    @classmethod
    def load(
        cls,
        config_file: Path | None = None,
        profile: str | None = None,
        *,
        remember: bool = True,
    ):
        """Load the user configuration with profile support.

        Args:
            config_file: TOML config file; defaults to `default_config_file_path`.
                A missing default file falls back to built-in defaults.
            profile: Profile to use (e.g. from ``--profile``). Precedence:
                `PROFILE_ENV_VAR` > ``profile`` > ``default_profile`` from the
                file > last used profile > ``base``.
            remember: Read/store the last used profile for ``config_file``.
        """
        profile = requested_profile(profile)
        path = config_file or cls.default_config_file_path()
        remembered = load_last_profile(path) if remember else None
        try:
            config = cls.from_toml(path, profile=profile, remembered_profile=remembered)
        except FileNotFoundError as exc:
            if config_file is not None:
                raise
            if profile not in (None, BASE_PROFILE):
                raise ConfigurationError(
                    f"Profile {profile!r} requested, but there is no config file "
                    f"at {path}."
                ) from exc
            _LOGGER.debug("No user configuration file.", exc_info=exc)
            return cls()
        if remember:
            save_last_profile(path, config.profile)
        return config

    @classmethod
    def _read_profiles(
        cls, config_file: Path | None = None
    ) -> tuple[Path, dict[str, Profile], str | None]:
        path = config_file or cls.default_config_file_path()
        try:
            with open(path, "rb") as _f:
                raw = tomllib.load(_f)
        except FileNotFoundError:
            if config_file is not None:
                raise
            raw = {}
        _, profiles, default_profile = read_profiles(raw, path)
        return path, profiles, default_profile

    @classmethod
    def available_profiles(cls, config_file: Path | None = None) -> dict[str, Profile]:
        """Return the profiles defined for ``config_file`` (and its sidecars)."""
        return cls._read_profiles(config_file)[1]

    @classmethod
    def profiles_info(
        cls, config_file: Path | None = None, profile: str | None = None
    ) -> tuple[dict[str, Profile], str]:
        """Return the available profiles and the one `load` would select."""
        profile = requested_profile(profile)
        path, profiles, default_profile = cls._read_profiles(config_file)
        active = resolve_profile_name(
            profiles, profile, default_profile, load_last_profile(path)
        )
        return profiles, active

    def with_profile(self, profile: str) -> Configuration:
        """Reload this configuration's file with ``profile`` and remember it.

        An explicit, interactive choice: `PROFILE_ENV_VAR` does not apply.
        """
        config = type(self).from_toml(self._file, profile=profile)
        save_last_profile(self._file, config.profile)
        return config


if __name__ == "__main__":
    from rich.pretty import pprint

    _p = Path(__file__).parent / "default_config.toml"
    c = Configuration.from_toml(_p)
    pprint(c)
    print(c.kafka)
    print(type(c.kafka))
    print(KafkaConfiguration())
    print(type(KafkaConfiguration()))
    print(c.connect)
    print(c.registry)
