from __future__ import annotations

import logging
from collections.abc import Generator
from typing import TYPE_CHECKING, ClassVar, cast

from textual.reactive import Reactive, reactive
from textual.widgets import (
    DataTable,
)

from lazy_kafka.topic import (
    KafkaClient,
    KafkaTopicDetailsClient,
    Topic,
    TopicData,
    TopicMetadata,
)
from lazy_kafka.widgets._status import Status
from lazy_kafka.widgets.common import (
    WidgetWithDataTable,
)
from lazy_kafka.widgets.topic_details import TopicDetails

if TYPE_CHECKING:
    from textual.widget import Widget

_LOGGER = logging.getLogger(__name__)


class TopicPanel(WidgetWithDataTable[Topic, Topic]):
    """Topics widget."""

    BORDER_TITLE = "Topics"
    BORDER_SUBTITLE = "status"
    BINDINGS: ClassVar[list] = [
        ("enter", "details", "Details"),
    ]

    selected_id: Reactive[str] = reactive(str)
    details: Reactive[TopicData | None] = reactive(None)

    def action_details(self):
        assert self.details is not None
        # `hook` is declared as `ProviderProtocol[Any, Any]` on the base
        # class; this widget is always constructed with a `KafkaClient` (see
        # `__init__`), which has the richer `.config`/`.registry` members.
        hook_client = cast("KafkaClient", self.hook)
        # Wire a dedicated details client for this topic (registry config and
        # AVRO decoding included) — the widget consumes it as injected.
        hook = KafkaTopicDetailsClient(
            hook_client.config,
            registry=getattr(hook_client, "registry", None),
            topic=self.details.topic,
        )
        self.app.push_screen(TopicDetails(hook=hook, topic=self.details.topic))

    def __init__(self, hook: KafkaClient, *args, **kwargs):
        self.subjects = {}
        self.hook = hook
        self.data_auto_refresh = False
        super().__init__(*args, **kwargs)
        _LOGGER.debug(self.subjects)

    def compose(self) -> Generator[Widget]:
        yield Status()
        yield DataTable(cursor_type="row", zebra_stripes=True)

    def on_mount(self):
        data_table = self.query_one(DataTable)
        data_table.add_column("Name")
        super().on_mount()

    def subject_to_table(self, response: dict[Topic, TopicMetadata], *args, **kwargs):
        return {i: i for i in response}

    def apply_filter(
        self, data: Topic, token: str, *, textual_styling="dark_orange"
    ) -> Topic:
        return Topic(
            data.replace(
                token,
                f"[{textual_styling}]{token}[/{textual_styling}]",
            )
        )
