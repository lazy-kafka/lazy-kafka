"""Application header.

Row 1: screen switch keys on the left, active profile on the right.
Row 2: the screen's other key bindings (a `Footer`).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

from rich.text import Text
from textual.containers import HorizontalGroup, VerticalGroup
from textual.widgets import Footer, Label, Static

if TYPE_CHECKING:
    from textual.app import ComposeResult
    from textual.events import Click

# (key, mode, label) of the app-wide screen switches shown in row 1. The keys
# must match the `switch_mode` bindings of `LazyKafka` (which use show=False so
# the Footer in row 2 doesn't list them again).
SCREEN_KEYS: tuple[tuple[str, str, str], ...] = (
    ("D", "dashboard", "Dashboard"),
    ("S", "settings", "Settings"),
    ("L", "logs", "Logs"),
)


class ScreenKey(Static):
    """Clickable `<key> <label>` switching to a mode; highlighted when active."""

    COMPONENT_CLASSES: ClassVar[set[str]] = {"screen-key--key"}

    DEFAULT_CSS = """
    ScreenKey {
        width: auto;
        padding: 0 1;
        color: $foreground-muted;
    }
    ScreenKey > .screen-key--key {
        color: $accent;
        text-style: none;
    }
    /* Bold marks where the user is: only the active screen name is bold. */
    ScreenKey.-active {
        color: $foreground;
        text-style: bold;
    }
    """

    def __init__(self, key: str, mode: str, label: str) -> None:
        super().__init__(id=f"screen-key-{mode}")
        self.key = key
        self.mode = mode
        self.label = label

    def render(self) -> Text:
        return Text.assemble(
            (self.key, self.get_component_rich_style("screen-key--key")),
            " ",
            self.label,
        )

    async def on_click(self, event: Click) -> None:
        event.stop()
        await self.app.run_action(f"switch_mode({self.mode!r})")


class AppHeader(VerticalGroup):
    """Full-width, fixed-size two-row top bar, whatever the bindings are.

    Compose exactly one per screen, instead of a bare `Footer`/`Header`.
    """

    DEFAULT_CSS = """
    AppHeader {
        dock: top;
        width: 100%;
        height: 2;
        background: $background-lighten-3;
    }
    AppHeader > #header-screens {
        height: 1;
    }
    AppHeader #header-screens-spacer {
        width: 1fr;
    }
    AppHeader #header-profile {
        width: auto;
        padding: 0 1;
        color: $primary;
        text-style: bold;
    }
    AppHeader > Footer {
        dock: none;
        width: 100%;
        background: transparent;
    }
    """

    def __init__(self, *, show_command_palette: bool = True) -> None:
        super().__init__()
        self._show_command_palette = show_command_palette

    def compose(self) -> ComposeResult:
        config = getattr(self.app, "lazy_kafka_config", None)
        with HorizontalGroup(id="header-screens"):
            for key, mode, label in SCREEN_KEYS:
                yield ScreenKey(key, mode, label)
            yield Static(id="header-screens-spacer")
            yield Label(getattr(config, "profile", ""), id="header-profile")
        yield Footer(show_command_palette=self._show_command_palette)

    def on_mount(self) -> None:
        if "active_profile" in type(self.app)._reactives:
            self.watch(self.app, "active_profile", self._update_profile)
        # The mode is only final once `switch_mode` publishes it; at mount time
        # a freshly created mode screen isn't the current one yet.
        self.app.mode_change_signal.subscribe(self, self._update_mode)
        self._update_mode(self.app.current_mode)

    def _update_mode(self, mode: str) -> None:
        for screen_key in self.query(ScreenKey):
            screen_key.set_class(screen_key.mode == mode, "-active")

    def _update_profile(self, profile: str) -> None:
        self.query_one("#header-profile", Label).update(profile)
