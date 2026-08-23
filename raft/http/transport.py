from __future__ import annotations

import threading
from typing import Any, Callable

import httpx

from raft.core.messages import (
    AppendEntries,
    AppendEntriesReply,
    Message,
    RequestVote,
    RequestVoteReply,
)
from raft.core.node import DEFAULT_HEARTBEAT_INTERVAL
from raft.core.ports import Transport

RPC_TIMEOUT = DEFAULT_HEARTBEAT_INTERVAL + 0.2

_ROUTES: dict[type, tuple[str, type[Message]]] = {
    RequestVote: ("/raft/request_vote", RequestVoteReply),
    AppendEntries: ("/raft/append_entries", AppendEntriesReply),
}


class HttpTransport(Transport):
    """Fire-and-forget: `send` spawns a background thread and hands the reply to `on_reply`."""

    def __init__(
        self,
        peer_urls: dict[str, str],
        on_reply: Callable[[str, Any], None] | None = None,
    ) -> None:
        self.peer_urls = peer_urls
        self.on_reply = (
            on_reply if on_reply is not None else (lambda sender, reply: None)
        )
        self._in_flight: set[str] = set()
        self._lock = threading.Lock()
        self._client = httpx.Client(timeout=RPC_TIMEOUT)

    def send(self, target: str, message: Any) -> None:
        if self._reserve(target):
            threading.Thread(
                target=self._deliver, args=(target, message), daemon=True
            ).start()

    def _reserve(self, target: str) -> bool:
        """Claim the in-flight slot for `target`; False if one's already claimed."""
        with self._lock:
            if target in self._in_flight:
                return False
            self._in_flight.add(target)
            return True

    def _deliver(self, target: str, message: Message) -> None:
        try:
            path, reply_model = _ROUTES[type(message)]
            url = f"{self.peer_urls[target]}{path}"
            response = self._client.post(
                url,
                content=message.model_dump_json(),
                headers={"Content-Type": "application/json"},
            )
            response.raise_for_status()
            reply = reply_model.model_validate_json(response.content)
            self.on_reply(target, reply)
        except (httpx.HTTPError, ValueError):
            pass
        finally:
            with self._lock:
                self._in_flight.discard(target)
