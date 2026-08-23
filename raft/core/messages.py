from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict


class Role(str, Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


class Message(BaseModel):
    model_config = ConfigDict(frozen=True)


class LogEntry(Message):
    term: int
    command: Any


class RequestVote(Message):
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


class RequestVoteReply(Message):
    term: int
    vote_granted: bool


class AppendEntries(Message):
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: tuple[LogEntry, ...]
    leader_commit: int


class AppendEntriesReply(Message):
    term: int
    success: bool
    match_index: int = 0
    conflict_index: int = 0
