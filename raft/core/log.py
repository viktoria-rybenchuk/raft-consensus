from __future__ import annotations

from typing import Iterator

from raft.core.messages import LogEntry


class Log:
    def __init__(self) -> None:
        self._entries: list[LogEntry] = []

    @property
    def last_index(self) -> int:
        return len(self._entries)

    @property
    def last_term(self) -> int:
        return self._entries[-1].term if self._entries else 0

    @staticmethod
    def _check_index(index: int) -> None:
        if index < 1:
            raise IndexError(f"log index {index} must be >= 1")

    def term_at(self, index: int) -> int:
        return self.entry_at(index).term if index else 0

    def entry_at(self, index: int) -> LogEntry:
        self._check_index(index)
        if index > self.last_index:
            raise IndexError(f"log index {index} out of range 1..{self.last_index}")
        return self._entries[index - 1]

    def append(self, *entries: LogEntry) -> None:
        self._entries.extend(entries)

    def truncate_from(self, index: int) -> None:
        self._check_index(index)
        del self._entries[index - 1 :]

    def entries_from(self, index: int) -> tuple:
        self._check_index(index)
        return tuple(self._entries[index - 1 :])

    def __iter__(self) -> Iterator[LogEntry]:
        return iter(self._entries)
