from __future__ import annotations

from collections.abc import Awaitable
from typing import Protocol, TypeVar, runtime_checkable

StrLike_co = TypeVar("StrLike_co", covariant=True, bound=str)
"""Type for str derived types e.g.: topic.Topic."""


@runtime_checkable
class ProviderProtocol[T, S](Protocol):
    # Plain (non-`async def`) methods returning `Awaitable[...]`: some
    # implementers (e.g. `KafkaClient.asubjects`) return an `asyncio.Future`
    # directly rather than defining a coroutine function, which is awaitable
    # but not assignable to an `async def`-typed protocol member.
    def aget_details(self, *args, **kwargs) -> Awaitable[T]: ...

    def asubjects(self, *args, **kwargs) -> Awaitable[S]: ...
