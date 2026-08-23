from __future__ import annotations

import threading
import time
from typing import Any, Callable

from raft.core.messages import (
    AppendEntries,
    AppendEntriesReply,
    RequestVote,
    RequestVoteReply,
)
from raft.core.node import Node


class PeriodicTask:
    def __init__(self, callback: Callable[[], None], interval: float):
        self.callback = callback
        self.interval = interval
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=1.0)

    def _loop(self) -> None:
        while not self._stop.is_set():
            self.callback()
            self._stop.wait(self.interval)


class NodeRuntime:
    def __init__(self, node: Node, tick_interval: float = 0.05):
        self.node = node
        self.lock = threading.RLock()
        self.partitioned = False
        self._ticker = PeriodicTask(self._tick, tick_interval)

    def _call_node(self, method: Callable, *args: Any) -> Any:
        """Run a Node handler under the lock, stamping the current time."""
        with self.lock:
            return method(*args, time.monotonic())

    def on_reply(self, sender: str, reply: Any) -> None:
        if self.partitioned:
            return
        if isinstance(reply, RequestVoteReply):
            self._call_node(self.node.handle_request_vote_reply, sender, reply)
        elif isinstance(reply, AppendEntriesReply):
            self._call_node(self.node.handle_append_entries_reply, sender, reply)

    def start(self) -> None:
        self._ticker.start()

    def stop(self) -> None:
        self._ticker.stop()

    def _tick(self) -> None:
        if not self.partitioned:
            self._call_node(self.node.check_timers)

    def submit(self, command: Any) -> tuple[bool, str | None]:
        """Append a client command; (accepted, current leader hint)."""
        with self.lock:
            accepted = self.node.client_request(command, time.monotonic())
            return accepted, self.node.leader_id

    def status(self) -> dict:
        with self.lock:
            status = self.node.status()
        return {**status, "partitioned": self.partitioned}

    def handle_request_vote(self, request: RequestVote) -> RequestVoteReply:
        return self._call_node(self.node.handle_request_vote, request)

    def handle_append_entries(self, request: AppendEntries) -> AppendEntriesReply:
        return self._call_node(self.node.handle_append_entries, request)
