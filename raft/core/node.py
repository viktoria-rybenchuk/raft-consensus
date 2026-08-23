from __future__ import annotations

import random
from typing import Any

from raft.core.log import Log
from raft.core.messages import (
    AppendEntries,
    AppendEntriesReply,
    LogEntry,
    RequestVote,
    RequestVoteReply,
    Role,
)
from raft.core.ports import Transport

DEFAULT_HEARTBEAT_INTERVAL = 0.3  # seconds


class Node:
    def __init__(
        self,
        node_id: str,
        peers: list[str],
        transport: Transport,
        election_timeout: tuple[float, float] = (1.0, 2.0),
        heartbeat_interval: float = DEFAULT_HEARTBEAT_INTERVAL,
        election_rng: random.Random | None = None,
    ) -> None:
        self.node_id = node_id
        self.peers = peers
        self.transport = transport
        self.election_timeout = election_timeout
        self.heartbeat_interval = heartbeat_interval
        self._election_rng = (
            election_rng if election_rng is not None else random.Random()
        )

        self.current_term = 0
        self.voted_for: str | None = None
        self.log = Log()

        self.commit_index = 0
        self.role = Role.FOLLOWER
        self.leader_id: str | None = None

        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}

        self.votes: set[str] = set()

        self.election_deadline: float | None = None
        self.heartbeat_due: float = 0.0

    @property
    def majority(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    def _reset_election_timer(self, now: float) -> None:
        low, high = self.election_timeout
        self.election_deadline = now + self._election_rng.uniform(low, high)

    def _step_down_if_stale(self, term: int) -> None:
        """A newer term always wins: adopt it and become a follower."""
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.role = Role.FOLLOWER
            self.leader_id = None
            self.election_deadline = None

    def check_timers(self, now: float) -> None:
        """Call regularly: a leader pings; others elect if the leader is quiet too long."""
        if self.role is Role.LEADER:
            if now >= self.heartbeat_due:
                self.heartbeat_due = now + self.heartbeat_interval
                self._send_heartbeats()
            return

        if self.election_deadline is None:
            self._reset_election_timer(now)
        if now >= self.election_deadline:
            self._start_election(now)

    def _start_election(self, now: float) -> None:
        """Become a candidate and ask peers for votes."""
        self.role = Role.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self.votes = {self.node_id}
        self._reset_election_timer(now)

        request = RequestVote(
            term=self.current_term,
            candidate_id=self.node_id,
            last_log_index=self.log.last_index,
            last_log_term=self.log.last_term,
        )
        for peer in self.peers:
            self.transport.send(peer, request)

        self._become_leader_if_majority(now)

    def _become_leader_if_majority(self, now: float) -> None:
        if len(self.votes) < self.majority:
            return
        self.role = Role.LEADER
        self.leader_id = self.node_id
        self.next_index = {peer: self.log.last_index + 1 for peer in self.peers}
        self.match_index = {peer: 0 for peer in self.peers}
        self.heartbeat_due = now + self.heartbeat_interval
        self._send_heartbeats()

    def _send_heartbeats(self) -> None:
        """Send entries (or an empty ping) to every peer."""
        for peer in self.peers:
            self._replicate_to(peer)

    def _replicate_to(self, peer: str) -> None:
        """Send what the peer is missing (an empty ping if it's caught up)."""
        next_index = self.next_index[peer]
        prev_index = next_index - 1
        request = AppendEntries(
            term=self.current_term,
            leader_id=self.node_id,
            prev_log_index=prev_index,
            prev_log_term=self.log.term_at(prev_index),
            entries=self.log.entries_from(next_index),
            leader_commit=self.commit_index,
        )
        self.transport.send(peer, request)

    def client_request(self, command: Any, now: float) -> bool:
        """Append a client command and replicate it — leader only, else False."""
        if self.role is not Role.LEADER:
            return False

        self.log.append(LogEntry(term=self.current_term, command=command))
        self.heartbeat_due = now
        self._advance_commit_index()
        return True

    def handle_request_vote(self, req: RequestVote, now: float) -> RequestVoteReply:
        """Grant a vote unless we already voted or our log is more complete."""
        self._step_down_if_stale(req.term)

        if req.term < self.current_term:
            return RequestVoteReply(term=self.current_term, vote_granted=False)

        candidate_up_to_date = (req.last_log_term, req.last_log_index) >= (
            self.log.last_term,
            self.log.last_index,
        )
        grant = self.voted_for in (None, req.candidate_id) and candidate_up_to_date
        if grant:
            self.voted_for = req.candidate_id
            self._reset_election_timer(now)
        return RequestVoteReply(term=self.current_term, vote_granted=grant)

    def handle_request_vote_reply(
        self, sender: str, reply: RequestVoteReply, now: float
    ) -> None:
        """Count the vote; a majority makes us leader."""
        self._step_down_if_stale(reply.term)

        if self.role is not Role.CANDIDATE or reply.term != self.current_term:
            return
        if not reply.vote_granted:
            return

        self.votes.add(sender)
        self._become_leader_if_majority(now)

    def handle_append_entries(
        self, req: AppendEntries, now: float
    ) -> AppendEntriesReply:
        """Fit the leader's entries into our log, fixing conflicts."""
        self._step_down_if_stale(req.term)

        if req.term < self.current_term:
            return AppendEntriesReply(term=self.current_term, success=False)

        assert not (
            self.role is Role.LEADER and req.term == self.current_term
        ), "two leaders in one term"

        self.role = Role.FOLLOWER
        self.leader_id = req.leader_id
        self._reset_election_timer(now)

        log_is_consistent = req.prev_log_index <= self.log.last_index and (
            self.log.term_at(req.prev_log_index) == req.prev_log_term
        )
        if not log_is_consistent:
            return AppendEntriesReply(
                term=self.current_term,
                success=False,
                conflict_index=self._conflict_hint(req.prev_log_index),
            )

        self._merge_replicated_entries(req.prev_log_index, req.entries)

        match_index = req.prev_log_index + len(req.entries)
        self.commit_index = max(self.commit_index, min(req.leader_commit, match_index))

        return AppendEntriesReply(
            term=self.current_term, success=True, match_index=match_index
        )

    def _conflict_hint(self, prev_log_index: int) -> int:
        """Where the leader should retry from: past our log, or the conflicting term's start."""
        if prev_log_index > self.log.last_index:
            return self.log.last_index + 1
        conflict_term = self.log.term_at(prev_log_index)
        index = prev_log_index
        while index > 1 and self.log.term_at(index - 1) == conflict_term:
            index -= 1
        return index

    def _merge_replicated_entries(
        self, prev_log_index: int, entries: tuple[LogEntry, ...]
    ) -> None:
        """Truncate on the first term conflict, never on a match - keeps duplicate RPCs idempotent."""
        for offset, entry in enumerate(entries):
            index = prev_log_index + 1 + offset
            if index > self.log.last_index or self.log.term_at(index) != entry.term:
                self.log.truncate_from(index)
                self.log.append(*entries[offset:])
                return

    def handle_append_entries_reply(
        self, sender: str, reply: AppendEntriesReply, now: float
    ) -> None:
        """Track the follower's progress; commit what a majority holds."""
        self._step_down_if_stale(reply.term)

        if self.role is not Role.LEADER or reply.term != self.current_term:
            return

        if reply.success:
            self.match_index[sender] = max(self.match_index[sender], reply.match_index)
            self.next_index[sender] = self.match_index[sender] + 1
            self._advance_commit_index()
        else:
            self.next_index[sender] = max(
                1, min(self.next_index[sender] - 1, reply.conflict_index)
            )
            self._replicate_to(sender)

    def _advance_commit_index(self) -> None:
        """Commit the highest majority-held index from our own term only."""
        for index in range(self.log.last_index, self.commit_index, -1):
            if self.log.term_at(index) != self.current_term:
                continue
            replica_count = 1 + sum(
                1 for match in self.match_index.values() if match >= index
            )
            if replica_count >= self.majority:
                self.commit_index = index
                break

    def status(self) -> dict:
        return {
            "id": self.node_id,
            "role": self.role.value,
            "term": self.current_term,
            "leader_id": self.leader_id,
            "commit_index": self.commit_index,
            "log": [{"term": e.term, "command": e.command} for e in self.log],
        }
