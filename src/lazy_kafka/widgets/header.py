"""Application header: key bindings on the left, active profile on the right."""

from __future__ import annotations

from typing import TYPE_CHECKING

from textual.containers import HorizontalGroup
from textual.widgets import Footer, Label

if TYPE_CHECKING:
    from textual.app import ComposeResult


class AppHeader(HorizontalGroup):
    """Full-width top bar with a fixed background, whatever the bindings are.

    Wraps the screen's `Footer` (key bindings) and shows the active
    configuration profile in the top right corner. Compose exactly one per
    screen, instead of a bare `Footer`/`Header`.
    """

    DEFAULT_CSS = """
    AppHeader {
        dock: top;
        width: 100%;
        height: 1;
        background: $background-lighten-3;
    }
    AppHeader > Footer {
        dock: none;
        width: 1fr;
        background: transparent;
    }
    AppHeader > #header-profile {
        width: auto;
        padding: 0 1;
        color: $primary;
        text-style: bold;
    }
    """

    def __init__(self, *, show_command_palette: bool = True) -> None:
        super().__init__()
        self._show_command_palette = show_command_palette

    def compose(self) -> ComposeResult:
        yield Footer(show_command_palette=self._show_command_palette)
        config = getattr(self.app, "lazy_kafka_config", None)
        yield Label(getattr(config, "profile", ""), id="header-profile")

    def on_mount(self) -> None:
        if "active_profile" in type(self.app)._reactives:
            self.watch(self.app, "active_profile", self._update_profile)

    def _update_profile(self, profile: str) -> None:
        self.query_one("#header-profile", Label).update(profile)
