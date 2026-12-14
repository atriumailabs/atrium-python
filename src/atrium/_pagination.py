"""Cursor pages. A page has ``data``, ``has_more`` and ``next_cursor``; iterating it walks every item
across pages, fetching the next one when needed."""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING, Any, AsyncIterator, Generator, Generic, Iterator, TypeVar

from pydantic import BaseModel

from ._base import Request, RequestOptions, validate_model

if TYPE_CHECKING:
    from ._client import AsyncAtrium, Atrium

__all__ = ["AsyncPage", "SyncPage"]

T = TypeVar("T", bound=BaseModel)


def _next_request(request: Request, cursor: str) -> Request:
    return dataclasses.replace(request, query={**(request.query or {}), "cursor": cursor})


class SyncPage(Generic[T]):
    """One page of a list. Iterate it for every item from here on."""

    def __init__(
        self,
        client: Atrium,
        request: Request,
        item: type[T],
        options: RequestOptions | None,
        body: dict[str, Any],
    ) -> None:
        self._client, self._request, self._item, self._options = client, request, item, options
        self.data: list[T] = [validate_model(item, x) for x in body.get("data", [])]
        self.has_more: bool = bool(body.get("has_more"))
        self.next_cursor: str | None = body.get("next_cursor")

    def has_next_page(self) -> bool:
        return self.has_more and self.next_cursor is not None

    def get_next_page(self) -> SyncPage[T]:
        """The next page; raises when there is none (check ``has_next_page()`` first)."""
        if not self.has_next_page() or self.next_cursor is None:
            raise RuntimeError("This is the last page.")
        return self._client._list(_next_request(self._request, self.next_cursor), self._item, self._options)

    def __iter__(self) -> Iterator[T]:
        page: SyncPage[T] = self
        while True:
            yield from page.data
            if not page.has_next_page():
                return
            page = page.get_next_page()

    def __repr__(self) -> str:
        return f"SyncPage(data=[{len(self.data)} items], has_more={self.has_more})"


class AsyncPage(Generic[T]):
    """One page of a list, async. ``await client.x.list()`` gives a page; ``async for`` walks every item."""

    def __init__(
        self,
        client: AsyncAtrium,
        request: Request,
        item: type[T],
        options: RequestOptions | None,
        body: dict[str, Any] | None = None,
    ) -> None:
        self._client, self._request, self._item, self._options = client, request, item, options
        self._loaded = body is not None
        self.data: list[T] = []
        self.has_more = False
        self.next_cursor: str | None = None
        if body is not None:
            self._fill(body)

    def _fill(self, body: dict[str, Any]) -> None:
        self.data = [validate_model(self._item, x) for x in body.get("data", [])]
        self.has_more = bool(body.get("has_more"))
        self.next_cursor = body.get("next_cursor")
        self._loaded = True

    async def _load(self) -> AsyncPage[T]:
        if not self._loaded:
            self._fill(await self._client._request_json(self._request, self._options))
        return self

    def __await__(self) -> Generator[Any, None, AsyncPage[T]]:
        return self._load().__await__()

    def has_next_page(self) -> bool:
        return self.has_more and self.next_cursor is not None

    async def get_next_page(self) -> AsyncPage[T]:
        if not self.has_next_page() or self.next_cursor is None:
            raise RuntimeError("This is the last page.")
        return await AsyncPage(self._client, _next_request(self._request, self.next_cursor), self._item, self._options)

    async def __aiter__(self) -> AsyncIterator[T]:
        page = await self._load()
        while True:
            for x in page.data:
                yield x
            if not page.has_next_page():
                return
            page = await page.get_next_page()

    def __repr__(self) -> str:
        return f"AsyncPage(data=[{len(self.data)} items], has_more={self.has_more})"
