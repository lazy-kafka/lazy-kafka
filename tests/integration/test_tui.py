from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock

from textual.widget import Widget
from textual.widgets import DataTable

if TYPE_CHECKING:
    import pytest

    from lazy_kafka.topic import KafkaClient

from lazy_kafka.__main__ import LazyKafka
from lazy_kafka.widgets._logs import LogsWidget
from lazy_kafka.widgets.common import (
    DataTableCursorMixin,
    DetailsPanelMixin,
    SubjectDetails,
)


async def test_failed_background_task_is_reported_not_fatal():
    """A failing worker shows the error + report path; the app keeps running."""
    from lazy_kafka.errors import error_reports_dir

    async def fail() -> None:
        raise ValueError("broker [unreachable]")

    app = LazyKafka()
    async with app.run_test(size=(100, 40)) as pilot:
        await pilot.pause()
        worker = app.run_worker(fail())
        await pilot.pause(0.2)
        assert worker.is_finished
        assert app.is_running
        assert app.crash_report is None
        (report,) = error_reports_dir().glob("error-*.log")
        assert "ValueError: broker [unreachable]" in report.read_text()
        (notification,) = app._notifications
        assert notification.severity == "error"
        assert "ValueError: broker [unreachable]" in notification.message
        assert str(report) in notification.message


async def test_fatal_error_writes_a_crash_report():
    """Errors that break the UI still exit, but leave a report behind."""
    import pytest

    def boom() -> None:
        raise RuntimeError("handler exploded")

    app = LazyKafka()

    async def run() -> None:
        async with app.run_test(size=(100, 40)) as pilot:
            await pilot.pause()
            app.call_later(boom)
            await pilot.pause(0.2)

    with pytest.raises(RuntimeError, match="handler exploded"):
        await run()
    assert app.crash_report is not None
    assert "RuntimeError: handler exploded" in app.crash_report.read_text()


async def test_h_does_not_switch_to_a_missing_help_screen():
    """`h` used to switch to an unimplemented 'help' mode and crash."""
    app = LazyKafka()
    async with app.run_test(size=(100, 40)) as pilot:
        for mode_key, mode in (("S", "settings"), ("L", "logs")):
            await pilot.press(mode_key)
            await pilot.pause()
            await pilot.press("h")
            await pilot.pause()
            assert app.is_running
            assert app.current_mode == mode
            assert app.crash_report is None


async def test_app_runs_headless():
    app = LazyKafka()
    async with app.run_test(size=(100, 40)) as pilot:
        await pilot.pause()
        assert app.is_running
        # dashboard mode should be active after on_mount
        assert app.screen is not None
        tabs = app.screen.query_one("#tabs")
        assert tabs is not None


async def test_keyboard_bindings_headless():
    app = LazyKafka()
    async with app.run_test(size=(100, 40)) as pilot:
        await pilot.pause()
        await pilot.press("S")  # switch to settings mode
        await pilot.pause()
        assert app.screen.__class__.__name__ == "SettingsScreen"


async def test_settings_screen_shows_environment_metadata():
    """The settings screen must lead with version/runtime metadata."""
    import importlib.metadata
    import platform as pyplatform

    from textual.widgets import Static

    from lazy_kafka import __version__

    app = LazyKafka()
    async with app.run_test(size=(100, 40)) as pilot:
        await pilot.pause()
        await pilot.press("S")
        await pilot.pause()
        metadata = app.screen.query_one("#settings-metadata", Static)
        content = str(metadata.content)
        assert __version__ in content
        assert importlib.metadata.version("textual") in content
        assert pyplatform.python_version() in content
        # config file path is shown inside the metadata panel
        assert str(app._configuration_file.absolute()) in content
        # exactly one footer on the screen
        from textual.widgets import Footer

        assert len(app.screen.query(Footer)) == 1


async def test_active_profile_is_shown(tmp_path):
    """The active profile shows in the header's right corner and on settings."""
    from textual.widgets import Label, Static

    from lazy_kafka.config import Configuration

    config_file = tmp_path / "c.toml"
    config_file.write_text("[profiles.base]\n[profiles.dev]\n")
    app = LazyKafka(config=Configuration.load(config_file, "dev"))
    async with app.run_test(size=(100, 40)) as pilot:
        await pilot.pause()
        label = app.screen.query_one("#header-profile", Label)
        assert str(label.content) == "dev"
        assert label.region.right == 100
        assert label.styles.color == app.current_theme.to_color_system().primary
        await pilot.press("S")
        await pilot.pause()
        content = str(app.screen.query_one("#settings-metadata", Static).content)
        assert "Profile:" in content
        assert "dev" in content


async def test_header_is_full_width_on_every_screen():
    """The header bar keeps the app's full width, whatever the bindings are."""
    from textual.widgets import Footer
    from textual.widgets._footer import FooterKey

    from lazy_kafka.widgets.header import AppHeader, ScreenKey

    app = LazyKafka()
    async with app.run_test(size=(120, 40)) as pilot:
        await pilot.pause()
        # dashboard, settings and logs each have a different set of bindings
        for key, mode in (("", "dashboard"), ("S", "settings"), ("L", "logs")):
            if key:
                await pilot.press(key)
                await pilot.pause()
            assert app.current_mode == mode
            header = app.screen.query_one(AppHeader)
            assert header.region.y == 0
            assert header.region.width == 120
            # Row 1: screen switches (current one highlighted), row 2: bindings.
            active = [k.mode for k in header.query(ScreenKey) if k.has_class("-active")]
            assert active == [mode]
            for screen_key in header.query(ScreenKey):
                assert bool(screen_key.styles.text_style.bold) is (
                    screen_key.mode == mode
                )
            assert header.query_one("#header-screens").region.y == 0
            assert header.query_one(Footer).region.y == 1
            footer_labels = {k.description for k in header.query(FooterKey)}
            assert not footer_labels & {"Dashboard", "Settings", "Logs"}
            # One solid bar: the header paints the background, not the keys.
            assert header.styles.background.a == 1
            assert app.screen.query_one(Footer).styles.background.a == 0
            assert len(app.screen.query(Footer)) == 1


async def test_switch_profile_from_command_palette(tmp_path):
    """`Switch profile` lists profiles with their location and rebuilds the UI."""
    from textual.command import CommandList, CommandPalette
    from textual.widgets import Label, Static

    from lazy_kafka.config import Configuration, load_last_profile

    config_file = tmp_path / "c.toml"
    # Unreachable hosts: panels fail fast instead of touching real services.
    config_file.write_text(
        '[kafka]\nbootstrap_servers = "127.0.0.1:1"\ngroup_id = "base-group"\n'
        '[connect]\nhost = "http://127.0.0.1:1"\n'
        '[registry]\nhost = "http://127.0.0.1:1"\n'
        "[profiles.base]\n[profiles.test.kafka]\ngroup_id = 'test-group'\n"
    )
    sidecar = tmp_path / "c.prod.toml"
    sidecar.write_text('[kafka]\ngroup_id = "prod-group"\n')

    app = LazyKafka(config=Configuration.load(config_file, "base"))
    async with app.run_test(size=(110, 30)) as pilot:
        await pilot.pause()
        await pilot.press("S")  # visit settings so its screen gets cached
        await pilot.press("D")
        dashboard = app.screen

        app.action_switch_profile()
        await pilot.pause()
        palette = app.screen
        assert isinstance(palette, CommandPalette)
        await pilot.pause(0.3)
        options = palette.query_one(CommandList)
        prompts = [
            str(options.get_option_at_index(i).prompt)
            for i in range(options.option_count)
        ]
        assert prompts == [
            "base (current)\ndefault",
            f"test\n{config_file}",
            f"prod\n{sidecar}",
        ]

        await pilot.press(*"prod", "enter")
        await pilot.pause(0.3)
        assert app.screen is dashboard  # rebuilt in place
        assert app.active_profile == "prod"
        assert app.lazy_kafka_config.kafka.group_id == "prod-group"
        assert str(app.screen.query_one("#header-profile", Label).content) == "prod"
        assert load_last_profile(config_file) == "prod"

        await pilot.press("S")
        await pilot.pause()
        assert str(app.screen.query_one("#header-profile", Label).content) == "prod"
        content = str(app.screen.query_one("#settings-metadata", Static).content)
        assert "prod" in content


async def test_logs_screen_headless():
    """Pressing L must switch to the logs screen without raising (# set_focus)."""
    app = LazyKafka()
    async with app.run_test(size=(100, 40)) as pilot:
        await pilot.pause()
        await pilot.press("L")
        await pilot.pause()
        assert app.screen.__class__.__name__ == "LogsScreen"
        logs_widget = app.screen.query_one("LogsWidget")
        # the DataTable should have received focus from LogsWidget.on_mount
        assert app.focused is logs_widget.query_one("#logs-table")
        # exactly one footer, like the settings screen (regression: the
        # widget used to yield its own Footer, doubling the docked bar)
        from textual.widgets import Footer

        assert len(app.screen.query(Footer)) == 1


def test_logs_widget_reuses_common_mechanisms():
    """Logs table shares the vim-cursor and details-panel code with topic screens."""
    assert issubclass(LogsWidget, DataTableCursorMixin)
    assert issubclass(LogsWidget, DetailsPanelMixin)
    assert issubclass(SubjectDetails, Widget)
    assert DataTableCursorMixin.action_next_widget_item is not None


async def test_logs_zebra_vim_nav_and_details():
    """Logs table matches other screens: zebra rows, j/k navigation, and a
    bordered bottom panel with the selected message untruncated."""
    import logging as pylog

    from textual.widgets import DataTable

    long_message = "L" * 500
    app = LazyKafka()
    handler = app.log_handler
    handler.emit(pylog.LogRecord("x", pylog.INFO, "f", 1, "first message", (), None))
    handler.emit(pylog.LogRecord("x", pylog.WARNING, "f", 1, long_message, (), None))

    async with app.run_test(size=(120, 40)) as pilot:
        await pilot.press("L")
        await pilot.pause()
        table = app.screen.query_one("#logs-table", DataTable)
        assert table.zebra_stripes
        assert table.cursor_type == "row"
        assert table.row_count == 2

        # frame + black background, like the topic/message tables
        from textual.color import Color

        logs_widget = app.screen.query_one("LogsWidget")
        assert "has-border" in logs_widget.classes
        assert logs_widget.styles.border.top[0] == "round"
        assert table.styles.background == Color(0, 0, 0)

        await pilot.press("j")  # cursor down: row 0 -> 1
        await pilot.pause()
        await pilot.pause()
        assert table.cursor_row == 1

        # details panel docked at the bottom shows the full message
        details_panel = app.screen.query_one("SubjectDetails", SubjectDetails)
        assert details_panel.shown_details == long_message

        await pilot.press("k")  # cursor up: row 1 -> 0
        await pilot.pause()
        await pilot.pause()
        assert table.cursor_row == 0
        assert details_panel.shown_details == "first message"


async def test_logs_vim_jump_keys():
    """G jumps to the newest entry, gg to the oldest (standard vim)."""
    import logging as pylog

    app = LazyKafka()
    handler = app.log_handler
    for i in range(50):
        handler.emit(pylog.LogRecord("x", pylog.INFO, "f", 1, f"entry {i}", (), None))

    async with app.run_test(size=(120, 20)) as pilot:
        await pilot.press("L")
        await pilot.pause()
        table = app.screen.query_one("#logs-table", DataTable)

        await pilot.press("g", "g")
        await pilot.pause()
        assert table.cursor_row == 0

        # a rebuild must not yank the cursor away from the top
        handler.emit(pylog.LogRecord("x", pylog.INFO, "f", 1, "new entry", (), None))
        await pilot.pause(0.2)
        assert table.cursor_row == 0

        await pilot.press("G")
        await pilot.pause()
        assert table.cursor_row == table.row_count - 1

        # a rebuild must not yank the cursor away from the bottom
        handler.emit(pylog.LogRecord("x", pylog.INFO, "f", 1, "newer entry", (), None))
        await pilot.pause(0.2)
        assert table.cursor_row == table.row_count - 1

        # gg returns to the oldest entry
        await pilot.press("g", "g")
        await pilot.pause()
        await pilot.pause()
        assert table.cursor_row == 0

        # a lone g followed by a timeout must not move the cursor
        await pilot.press("G")
        await pilot.pause()
        bottom_row = table.row_count - 1
        await pilot.press("g")
        await pilot.pause(1.2)  # longer than _GG_TIMEOUT
        assert table.cursor_row == bottom_row
        await pilot.press("g")
        await pilot.pause()
        await pilot.pause()
        assert table.cursor_row == bottom_row


async def test_logs_level_column_coloring():
    """ERROR/INFO/WARNING cells carry rich styles; unknown levels stay plain."""
    from rich.text import Text

    from lazy_kafka.widgets._logs import LogEntry

    app = LazyKafka()
    handler = app.log_handler
    handler.entries.append(LogEntry("ERROR", "x", "boom"))
    handler.entries.append(LogEntry("INFO", "x", "ok"))
    handler.entries.append(LogEntry("WARNING", "x", "hmm"))
    handler.entries.append(LogEntry("NOTICE", "x", "unknown level"))

    async with app.run_test(size=(120, 30)) as pilot:
        await pilot.press("L")
        await pilot.pause()
        table = app.screen.query_one("#logs-table", DataTable)

        for row, (level, expected_style) in enumerate(
            [("ERROR", "red"), ("INFO", "green"), ("WARNING", "yellow")]
        ):
            cell = table.get_cell_at(type(table.cursor_coordinate)(row, 1))
            assert cell.plain == level
            assert cell.style == expected_style, (level, cell.style)
        unknown_cell = table.get_cell_at(type(table.cursor_coordinate)(3, 1))
        assert unknown_cell == "NOTICE"  # plain string, unstyled
        assert not isinstance(unknown_cell, Text)


async def test_log_handler_captures_without_console_output(capsys):
    """Reproduce main()'s logging setup: all records go to the LogHandler,
    and nothing is written to stdout/stderr."""
    import logging

    from lazy_kafka.widgets._logs import LogHandler

    handler = LogHandler()
    logging.basicConfig(level="NOTSET", handlers=[handler], force=True)
    try:
        logging.getLogger().setLevel("NOTSET")
        logging.getLogger("lazy_kafka.config").debug("Configfile path: /tmp/x.toml")
        logging.getLogger("lazy_kafka.config").info("hello")

        out, err = capsys.readouterr()
        assert out == ""
        assert err == ""
        levels = [entry.level for entry in handler.get_entries()]
        assert levels == ["DEBUG", "INFO"]
    finally:
        logging.getLogger().handlers.clear()


async def test_message_sparkline_shows_timestamp_distribution():
    """The Messages screen sparkline reflects the loaded messages' timestamps."""
    from unittest.mock import MagicMock

    from textual.widgets import Sparkline

    from lazy_kafka.topic import LazyKafkaMessage
    from lazy_kafka.widgets.topic_details import TopicDetails, TopicDetailsWidget

    messages = [
        LazyKafkaMessage(f"2024-01-01T00:00:{s:02d}+00:00", s, b"key", "body")
        for s in range(4)
    ]
    messages += [LazyKafkaMessage("2024-01-01T00:01:00+00:00", 4, b"key", "late")]

    app = LazyKafka()
    async with app.run_test(size=(120, 40)) as pilot:
        hook = MagicMock()
        hook.config = app.lazy_kafka_config.kafka
        # The widget consumes the injected hook as-is: keep its async
        # interface awaited, returning no rows.
        hook.asubjects = AsyncMock(return_value=[])
        hook.aget_details = AsyncMock(return_value={})
        await app.push_screen(TopicDetails(hook=hook, topic="test-topic"))
        await pilot.pause()

        details_widget = app.screen.query_one(TopicDetailsWidget)
        details_widget._update_sparkline(messages)
        await pilot.pause()

        sparkline = app.screen.query_one("#message-distribution", Sparkline)
        data = sparkline.data
        assert data is not None
        assert len(data) == 100
        assert sum(data) == 5
        # bucket i covers seconds [i * 0.6, (i + 1) * 0.6) of the message range
        # (0s..3s, plus the late message at 60s -> clamped into the last bucket)
        expected = [0] * 100
        for second in (0, 1, 2, 3):
            expected[int(second / 60 * 100)] += 1
        expected[99] += 1
        assert data == expected


async def test_topic_panels_fill_available_height(
    monkeypatch: pytest.MonkeyPatch,
):
    """The has-border panel must reach the bottom of the space below the Tabs
    (regression: max-height 90% + ContentSwitcher height:auto left a gap)."""

    from lazy_kafka.plugins.core_kafka import CoreKafkaPlugin
    from lazy_kafka.widgets.common import WidgetWithDataTable
    from lazy_kafka.widgets.topic import TopicPanel

    class _NoopHook:
        """Stands in for the Kafka hook: layout must not depend on a broker."""

        async def asubjects(self) -> dict[str, Any]:
            return {}

    def _fake_build_panel(self, config: Any):
        return TopicPanel(
            id=self.tab_id,
            classes="has-border",
            hook=cast("KafkaClient", _NoopHook()),
        )

    # The dashboard mounts a live TopicPanel only when its connection probe
    # succeeds; stub it so this layout test cannot depend on a local broker
    # (`query_one("WidgetWithDataTable")` would otherwise pick a *hidden*
    # inactive tab and compare a 0x0 region — the original CI failure).
    monkeypatch.setattr(CoreKafkaPlugin, "build_panel", _fake_build_panel)

    app = LazyKafka()
    async with app.run_test(size=(100, 40)) as pilot:
        await pilot.pause()
        from textual.widgets import Tabs

        from lazy_kafka.widgets.switcher import ContentSwitcher

        tabs = app.screen.query_one("#tabs", Tabs)
        switcher = app.screen.query_one("#main-content-switcher", ContentSwitcher)

        screen_region = app.screen.region
        switcher_region = switcher.region
        content = switcher.visible_content
        assert isinstance(content, WidgetWithDataTable), (
            f"expected a live panel below the tabs, got {content!r}"
        )
        panel_region = content.region

        # switcher fills everything below the Tabs
        margin_above = switcher_region.y - (tabs.region.y + tabs.region.height)
        assert margin_above <= 1
        assert (
            switcher_region.height
            >= screen_region.height - tabs.region.height - switcher_region.y - 1
        )
        # the bordered panel fills the switcher exactly
        assert panel_region.height == switcher_region.height, (
            f"panel {panel_region} vs switcher {switcher_region}"
        )
        # panel bottom lands at the screen bottom (footer is docked on top)
        assert panel_region.y + panel_region.height >= screen_region.height - 1
