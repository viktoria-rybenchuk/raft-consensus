from __future__ import annotations

from typing import Any, Protocol


class Transport(Protocol):
    def send(self, target: str, message: Any) -> None:
        """Fire-and-forget; replies arrive later via handle_*_reply."""
        ...
