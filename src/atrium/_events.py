"""The event type for what this SDK version does not know yet."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict

__all__ = ["UnknownEvent"]


class UnknownEvent(BaseModel):
    """An event of a type this SDK version doesn't know, or one that doesn't fit its model.

    ``type`` names it; every other field the API sent is kept as an attribute and in
    ``model_dump()``. Handle it by ``type`` or ignore it: a newer API can send new event types.
    """

    model_config = ConfigDict(extra="allow")
    type: str
