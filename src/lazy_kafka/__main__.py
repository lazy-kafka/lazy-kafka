from __future__ import annotations

import importlib.metadata
import logging
import platform
import sys
from functools import cached_property, partial
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, cast

from textual.app import App, ComposeResult, SystemCommand
from textual.binding import Binding
from textual.command import SimpleCommand
from textual.css.query import NoMatches
from textual.reactive import reactive
from textual.screen import Screen
from textual.worker import WorkerFailed

import lazy_kafka

if TYPE_CHECKING:
    from collections.abc import Iterable

    from textual.driver import Driver
    from textual.types import CSSPathType
from textual.widgets import (
    Label,
    Pretty,
    Static,
    Tab,
    Tabs,
)

from lazy_kafka.config import BASE_PROFILE, Configuration, Profile
from lazy_kafka.errors import describe, notify_error, write_error_report
from lazy_kafka.plugin import iter_plugins, load_builtin_plugins
from lazy_kafka.theme import frog_theme
from lazy_kafka.widgets._logs import LogHandler, LogsScreen
from lazy_kafka.widgets.header import AppHeader
from lazy_kafka.widgets.switcher import ContentSwitcher

_LOGGER = logging.getLogger(__name__)


class SettingsScreen(Screen):
    """Screen to display settings."""

    def compose(self) -> ComposeResult:
        app = cast("LazyKafka", self.app)
        assert app.lazy_kafka_config
        metadata = Static(
            "\n".join(
                [
                    f"  [bold]Version:[/]      [green]{lazy_kafka.__version__}[/]",
                    f"  [bold]Python:[/]       [green]{platform.python_version()}[/]",
                    f"  [bold]Textual:[/]      [green]{importlib.metadata.version('textual')}[/]",
                    f"  [bold]Platform:[/]     [green]{platform.platform()}[/]",
                    f"  [bold]Config file:[/]  [yellow]{app._configuration_file.absolute()}[/]",
                    f"  [bold]Profile:[/]      [yellow]{app.lazy_kafka_config.profile}[/]",
                ]
            ),
            id="settings-metadata",
        )
        metadata.border_title = "lazy-kafka environment"
        metadata.add_class("has-border")
        yield metadata
        yield Pretty(app.lazy_kafka_config)
        yield AppHeader()


class DashboardScreen(Screen):
    """Content screens."""

    BINDINGS: ClassVar[list] = [
        ("l", "next_tab", "→"),
        ("h", "previous_tab", "←"),
    ]

    def action_next_tab(self):
        self.query_one("#tabs", Tabs).action_next_tab()

    def action_previous_tab(self):
        self.query_one("#tabs", Tabs).action_previous_tab()

    def compose(self) -> ComposeResult:
        assert hasattr(self.app, "lazy_kafka_config"), (
            "Application failed to load configuration."
        )
        app = cast("LazyKafka", self.app)

        yield AppHeader(show_command_palette=False)

        plugins = list(iter_plugins())
        # TODO: panels should be lazy-mounted so their load_data only runs when
        # a tab is first visited by the user.
        yield Tabs(
            *(Tab(p.tab_label, id=p.tab_id) for p in plugins),
            id="tabs",
        )
        initial = plugins[0].tab_id if plugins else None
        with ContentSwitcher(initial=initial, id="main-content-switcher"):
            for plugin in plugins:
                result = plugin.build_panel(app.lazy_kafka_config)
                yield (
                    Label(result, id=plugin.tab_id)
                    if isinstance(result, str)
                    else result
                )

    def on_tabs_tab_activated(self, event: Tabs.TabActivated) -> None:
        """Handle TabActivated message sent by Tabs.

        Tab activated handler customized to focus the DataTable component of
        the current tab (this saves a 'Tab' key press).
        """
        cs = self.query_one("#main-content-switcher", ContentSwitcher)
        cs.current = event.tab.id
        if cs.visible_content is None:
            return
        try:
            self.set_focus(cs.visible_content)
        except NoMatches:
            _LOGGER.error("No DataTable component in %s", event.tab.id)


class LazyKafka(App[None]):
    """A Textual app to browse kafka related stuff'n such."""

    BINDINGS: ClassVar[list] = [
        # Screen switches are shown in the first `AppHeader` row (SCREEN_KEYS).
        Binding("D", "switch_mode('dashboard')", "Dashboard", show=False),
        Binding("S", "switch_mode('settings')", "Settings", show=False),
        Binding("L", "switch_mode('logs')", "Logs", show=False, priority=True),
    ]
    MODES: ClassVar[dict] = {
        "dashboard": DashboardScreen,
        "settings": SettingsScreen,
        "logs": LogsScreen,
    }

    CSS_PATH = "style.tcss"

    # Modes whose screens are built from the configuration; rebuilt when the
    # profile changes.
    _CONFIG_MODES: ClassVar[tuple[str, ...]] = ("dashboard", "settings")

    active_profile: reactive[str] = reactive("")
    """Name of the active configuration profile (shown in `AppHeader`)."""

    def __init__(
        self,
        driver_class: type[Driver] | None = None,
        css_path: CSSPathType | None = None,
        watch_css: bool = False,
        ansi_color: bool = False,
        log_handler: LogHandler | None = None,
        config: Configuration | None = None,
    ):
        if config is None:
            try:
                config = Configuration.load(remember=False)
            except Exception:  # noqa: BLE001 - any config failure falls back to defaults
                config = Configuration()
        self.lazy_kafka_config = config

        load_builtin_plugins()

        # Set up custom log handler for the logs widget
        # Don't set min_level here - it will be set after config is fully loaded in on_load
        max_entries = getattr(self.lazy_kafka_config, "max_log_entries", 1000)
        self.log_handler = log_handler or LogHandler(max_entries=max_entries)

        super().__init__(driver_class, css_path, watch_css, ansi_color)
        self.active_profile = config.profile
        self.crash_report: Path | None = None
        """Report of the fatal error that ended the app, if any."""

    @cached_property
    def _configuration_file(self) -> Path:
        return self.lazy_kafka_config._file

    def on_load(self):
        """Load action before anything visible happens."""
        try:
            # Reload configuration from file to get any updates
            config = Configuration.from_toml(
                self._configuration_file, profile=self.lazy_kafka_config.profile
            )
            _LOGGER.debug("app config: %s", config)

            # Update the stored config
            self.lazy_kafka_config = config

            # Update the log handler settings from the reloaded config
            # Note: max_entries was already set in __init__, but config might have changed
            self.log_handler.set_max_entries(config.max_log_entries)

            # The log level is now controlled by the LogsWidget, not the handler
            # The widget will use config.log_level as its initial filter level
        except Exception as e:  # noqa: BLE001 - never crash the TUI on bad config
            _LOGGER.error("Failed to load configuration: %s", e)

    def on_mount(self) -> None:
        self.register_theme(frog_theme)
        self.theme = "frog"
        self.switch_mode("dashboard")

    def _handle_exception(self, error: Exception) -> None:
        """Report unhandled exceptions; only exit when the UI can't recover.

        A failed worker (background task, e.g. loading data) leaves the UI
        intact: report it and keep running. Anything else broke a widget's
        message loop, so exit — after writing an error report.
        """
        if isinstance(error, WorkerFailed) and isinstance(error.error, Exception):
            notify_error(self, error.error, title="Background task failed")
            return
        self.crash_report = write_error_report(
            error, context="fatal: unhandled exception in the TUI"
        )
        super()._handle_exception(error)

    def get_system_commands(self, screen: Screen) -> Iterable[SystemCommand]:
        yield from super().get_system_commands(screen)
        yield SystemCommand(
            "Switch profile",
            f"Change the configuration profile (current: {self.active_profile})",
            self.action_switch_profile,
        )

    @staticmethod
    def _profile_location(profile: Profile, config_file: Path) -> str:
        """Where a profile comes from, shown under its name in the palette."""
        if profile.name == BASE_PROFILE:
            return "default"
        return ", ".join(
            str(config_file) if source == "inline" else source
            for source in profile.sources
        )

    def action_switch_profile(self) -> None:
        """Pick a profile from the command palette."""
        try:
            profiles = Configuration.available_profiles(self._configuration_file)
        except Exception as exc:  # noqa: BLE001 - report, never crash the TUI
            self.notify(str(exc), title="Cannot read profiles", severity="error")
            return
        self.search_commands(
            [
                SimpleCommand(
                    f"{name} (current)" if name == self.active_profile else name,
                    partial(self.switch_profile, name),
                    self._profile_location(profile, self._configuration_file),
                )
                for name, profile in profiles.items()
            ],
            placeholder="Switch to profile…",
        )

    async def switch_profile(self, name: str) -> None:
        """Reload the configuration with profile ``name`` and rebuild the UI."""
        if name == self.active_profile:
            return
        try:
            config = self.lazy_kafka_config.with_profile(name)
        except Exception as exc:  # noqa: BLE001 - report, never crash the TUI
            self.notify(str(exc), title="Cannot switch profile", severity="error")
            return
        _LOGGER.info("Switching to profile %r", name)
        self.lazy_kafka_config = config
        self.log_handler.set_max_entries(config.max_log_entries)
        self.active_profile = config.profile

        for mode in self._CONFIG_MODES:
            if mode == self.current_mode:
                # Drop screens opened on top (e.g. topic details) built from
                # the old configuration, then rebuild the base screen in place.
                while len(self.screen_stack) > 1:
                    await self.pop_screen()
                await self.screen.recompose()
            else:
                # Rebuilt lazily on the next visit.
                await self.remove_mode(mode)
                self.add_mode(mode, self.MODES[mode])
        self.notify(f"Switched to profile [b]{name}[/]")


def run_tui(config: Configuration) -> None:
    """Run the TUI with an already loaded configuration."""
    log_handler = LogHandler(max_entries=config.max_log_entries)

    # Route all log records into the in-app log handler (displayed on the
    # Logs screen, filtered at display level). No console handler here:
    # anything attached before app.run() would print straight to the
    # terminal and pollute the TUI's own output.
    logging.basicConfig(
        level="NOTSET",
        handlers=[log_handler],
        force=True,
    )
    logging.getLogger().setLevel("NOTSET")

    app = LazyKafka(log_handler=log_handler, config=config)
    app.run()
    if app.crash_report is not None:
        print(
            f"\nlazy-kafka crashed. Error report: {app.crash_report}",
            file=sys.stderr,
        )
        sys.exit(1)


def main():
    """Run the main entrypoint: the TUI without a sub-command, else the CLI."""
    from lazy_kafka.cli import app

    try:
        app()
    except Exception as error:  # noqa: BLE001 - last resort: report, don't dump
        path = write_error_report(error, context="fatal: unhandled exception")
        print(f"lazy-kafka: unexpected error: {describe(error)}", file=sys.stderr)
        if path:
            print(f"Error report: {path}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
