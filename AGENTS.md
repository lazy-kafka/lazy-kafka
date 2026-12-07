# Agent Notes

## Justfile / task runner hygiene

Do not add `just` (or any task-runner) recipes that are a trivial alias for a
single straightforward command, e.g.:

- `sync: uv sync` — just tell people to run `uv sync`.
- `install-cog: cargo install --locked cocogitto` — a one-liner someone runs
  once; document it in prose instead.
- `lint: ruff check .` / `format: ruff format .` — these are already obvious
  and memorable as `uv run ruff check .` / `uv run ruff format .`.

Every alias is something future readers have to discover, remember, and
maintain (keeping it in sync with the underlying tool's flags/version). Only
add a `just` recipe when it actually saves meaningful complexity: multiple
steps, non-obvious flags, conditional logic, or something people get wrong
when typed by hand (see `release` in `Justfile` for an example that's
justified). When in doubt, leave it out and just document the plain command.

## Nix / devenv vs. task runners

`devenv.nix` is responsible for provisioning tools (installing `uv`, `git`,
`just`, etc. and syncing the venv on shell entry). Don't duplicate that
responsibility in `Justfile` recipes (e.g. no `just install-uv` or similar) —
if a tool needs to be available, that's a `devenv.nix` change, not a `just`
command. Exception: tools intentionally left for the user/CI to install
explicitly (e.g. `cocogitto`, which is installed via `cargo install` directly
in `.github/workflows/release.yaml` and expected to be installed manually for
local release work) — don't add devenv/nix support for those unless asked.

## TUI architecture (Textual)

Entry point: `src/lazy_kafka/__main__.py` (`LazyKafka` app). Screens are
switched through `App.MODES` (`dashboard`, `settings`, `logs`) via key
bindings — no screen stacking for these; the app "changes mode", it does not
push modals.

### Screen/widget conventions (consistency rules)

- One `AppHeader` (`widgets/header.py`) per screen, composed by the
  **Screen**, never by its child widgets, and no bare `Header`/`Footer`.
  `AppHeader` is the full-width, two-row top bar: row 1 holds the screen
  switch keys (`SCREEN_KEYS`: `D`/`S`/`L`, bound in `LazyKafka` with
  `show=False`) and the active profile on the right; row 2 wraps the `Footer`
  (all other bindings). Screen switch keys are capitals. Don't re-add `Footer`/`Header` rules
  to `style.tcss`: app CSS overrides `AppHeader`'s `DEFAULT_CSS` (docked
  siblings overlap instead of stacking).
- `set_focus` exists on App/Screen only. On a widget use `widget.focus()`.
- Every `DataTable`: construct with `cursor_type="row", zebra_stripes=True`,
  give it `background: $background` (not `$surface`), transparent header,
  odd/even row backgrounds — copy the rules from
  `src/lazy_kafka/widgets/common.py` / `_logs.py`.
- Full-height table screens get their frame from the shared `has-border`
  class in `style.tcss` (round `$primary` border) plus a `border_title` set
  in `on_mount`. Don't redefine border CSS per widget.
- Selection/detail UX lives in `src/lazy_kafka/widgets/common.py`:
  - `WidgetWithDataTable` — base class for hook-fed table widgets
    (topics, messages, schema registry, connect).
  - `DataTableCursorMixin` — j/k cursor movement (vim style).
  - Vim jump keys follow the same cursor-based model (never raw view
    scrolling, which table rebuilds would fight): `G` = last row,
    `gg` = first row, and while the cursor sits on the last row, rebuilds
    keep following new entries.
    Note: textual 8.x does not support multi-key bindings — `Binding("g g")`
    registers a literal key no keypress can match. Sequences must be tracked
    manually (see `LogsWidget.action_handle_g` + pending timer).
  - `DetailsPanelMixin` — reactive `details` + `watch_details` that mounts a
    bordered `SubjectDetails` panel docked at the bottom.
  Any new table screen must reuse these mixins/classes instead of
  reimplementing navigation or a details pane.

### Logging

`main()` routes the root logger ONLY into the in-app `LogHandler`
(`widgets/_logs.py`); filtering happens at display level (`LogsWidget`).
Do not attach `logging.StreamHandler` or `TextualHandler` to the root logger:
before `app.run()` starts console capture, they print straight to the
terminal and pollute the TUI's clean startup. `LogsWidget` rebuilds its table
on a 0.1s interval but skips the rebuild when the filtered entry set and
level are unchanged; row keys are `f"log-{id(entry)}"` and selection/cursor
are preserved across rebuilds.

### Error handling (never crash on user actions)

Crashing the app on a recoverable error is a bug: the user clicks again and
it crashes again. Rules:

- Every unexpected exception is written to an error report
  (`lazy_kafka/errors.py`: `$XDG_STATE_HOME/lazy-kafka/errors/error-*.log`,
  last `MAX_ERROR_REPORTS` kept) and the user is shown the message **and the
  report path**.
- Recoverable (an action/load failed, UI intact): report and keep running.
  Catch it where you can restore the UI (e.g. stop `loading`) and call
  `notify_error(widget, exc, title=...)`. Failed `@work` workers are
  recoverable by default: `LazyKafka._handle_exception` turns `WorkerFailed`
  into `notify_error`. Do **not** use `@work(exit_on_error=False)` — it
  silently swallows the error (worker state changes don't bubble to the app).
- I/O (Kafka, HTTP, files) triggered by the user runs in a worker, never
  directly in a message/action handler: an exception in a handler kills that
  widget's message loop, so it is treated as fatal.
- Fatal (anything else): exiting is fine, but only after the report is
  written; `run_tui` prints the path, `main()` does the same for CLI errors.
- Expected conditions (empty topic, unknown offsets before the first fetch,
  retriable broker errors) are not errors: handle them, bounded (no endless
  polling).
- Tests: test fakes must implement what the widgets call; a missing method
  now surfaces as a failure instead of being swallowed.

### Testing the TUI

- Headless testing uses Textual's Pilot: `async with app.run_test(size=...)
  as pilot:` — no real terminal needed. Existing examples:
  `tests/integration/test_tui.py`.
- `pytest.ini` sets `--asyncio-mode=auto`: async test functions need no
  `@pytest.mark.asyncio` marker.
- `LazyKafka()` reads the user's real config (`~/.config/.lazy-kafka.toml`);
  missing file is handled and falls back to defaults. To control logging in
  tests, pass a dedicated `LogHandler` (or emit records via
  `handler.emit(logging.LogRecord(...))`) — pytest's global root-logger state
  can point elsewhere.
- Assert rendering by inspecting the DOM (`app.screen`,
  `query_one(...)`, `styles.*`) — `App.export_text` does not exist in
  textual 8.x.

