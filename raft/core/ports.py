from __future__ import annotations

from typing import Any, Protocol


class Transport(Protocol):
    def send(self, target: str, message: Any) -> None:
        """Send without waiting; a reply, if any, comes later on its own."""
        ...
