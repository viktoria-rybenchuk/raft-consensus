"""In-memory test harness: fake network + fake clock, fully deterministic."""

from __future__ import annotations

import random

from raft.core.messages import AppendEntries, RequestVote, Role
from raft.core.node import Node
from raft.core.ports import Transport


class RecordingTransport(Transport):
    """Transport double for direct-handler tests: records instead of sending."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, object]] = []

    def send(self, target: str, message) -> None:
        self.sent.append((target, message))


class MemoryTransport(Transport):
    """One per node: `send` queues on the Cluster, which delivers in `step`."""

    def __init__(self, node_id: str, cluster: "Cluster") -> None:
        self.node_id = node_id
        self.cluster = cluster

    def send(self, target: str, message) -> None:
        self.cluster.outbox.append((self.node_id, target, message))


class Cluster:
    def __init__(
        self,
        ids: list[str],
        seed: int = 0,
        drop_rate: float = 0.0,
        **node_kwargs,
    ) -> None:
        self.ids = list(ids)
        self.now = 0.0
        self.outbox: list[tuple[str, str, object]] = []
        self.running: set[str] = set(ids)
        self.partitioned: set[str] = set()
        self.drop_rate = drop_rate
        self._fault_rng = random.Random(f"{seed}:faults")
        self._drop_next: set[tuple[str, str]] = set()
        self.nodes: dict[str, Node] = {}

        for i, node_id in enumerate(ids):
            peers = [p for p in ids if p != node_id]
            transport = MemoryTransport(node_id, self)
            election_rng = random.Random(f"{seed}:{node_id}")
            self.nodes[node_id] = Node(
                node_id,
                peers,
                transport,
                election_rng=election_rng,
                **node_kwargs,
            )

    def stop(self, node_id: str) -> None:
        self.running.discard(node_id)

    def start(self, node_id: str) -> None:
        self.running.add(node_id)

    def partition(self, node_id: str) -> None:
        self.partitioned.add(node_id)

    def heal(self, node_id: str) -> None:
        self.partitioned.discard(node_id)

    def drop_next(self, sender_id: str, target_id: str) -> None:
        """Drop the next message from sender to target (one-shot)."""
        self._drop_next.add((sender_id, target_id))

    def force_election(self, node_id: str, hold_off: float = 100.0) -> None:
        """Make `node_id` the next node to time out, so safety scenarios can
        script who wins each election. Other nodes are held off; a message
        from the new leader re-arms their deadlines normally."""
        for nid, node in self.nodes.items():
            node.election_deadline = self.now + (0.0 if nid == node_id else hold_off)

    def step(self, dt: float = 0.05) -> None:
        self.now += dt
        # Partitioned nodes still run timers; only their messages are dropped.
        for node_id in list(self.running):
            self.nodes[node_id].check_timers(self.now)
        self._deliver_outbox()

    def _deliver_outbox(self) -> None:
        pending, self.outbox = self.outbox, []
        for sender_id, target_id, message in pending:
            if not self._deliverable(sender_id, target_id):
                continue
            sender = self.nodes[sender_id]
            target = self.nodes[target_id]
            if isinstance(message, RequestVote):
                reply = target.handle_request_vote(message, self.now)
                sender.handle_request_vote_reply(target_id, reply, self.now)
            elif isinstance(message, AppendEntries):
                reply = target.handle_append_entries(message, self.now)
                sender.handle_append_entries_reply(target_id, reply, self.now)
            else:
                raise TypeError(f"unknown message type: {type(message)!r}")

    def _deliverable(self, sender_id: str, target_id: str) -> bool:
        if (sender_id, target_id) in self._drop_next:
            self._drop_next.discard((sender_id, target_id))
            return False
        if self.drop_rate and self._fault_rng.random() < self.drop_rate:
            return False
        return (
            sender_id in self.running
            and target_id in self.running
            and sender_id not in self.partitioned
            and target_id not in self.partitioned
        )

    def run_until(self, predicate, timeout: float = 10.0, dt: float = 0.05) -> None:
        deadline = self.now + timeout
        while not predicate():
            if self.now >= deadline:
                raise TimeoutError(
                    f"condition not met within {timeout}s of simulated time"
                )
            self.step(dt)

    # --- assertions/helpers ---

    def leaders(self) -> list[Node]:
        return [
            self.nodes[node_id]
            for node_id in self.running
            if self.nodes[node_id].role is Role.LEADER
        ]

    def leader(self) -> Node | None:
        """The single leader, or None. Two leaders = fail loudly.
        (A transient stale leader is legal — use `leaders()` there.)"""
        leaders = self.leaders()
        assert len(leaders) <= 1, f"multiple leaders: {[n.node_id for n in leaders]}"
        return leaders[0] if leaders else None

    def logs_equal(self, ids: list[str] | None = None) -> bool:
        target_ids = ids if ids is not None else self.ids
        logs = [list(self.nodes[node_id].log) for node_id in target_ids]
        return all(log == logs[0] for log in logs)

    def committed(self, node_id: str) -> list:
        node = self.nodes[node_id]
        return [node.log.entry_at(i).command for i in range(1, node.commit_index + 1)]


def elect_leader(cluster: Cluster) -> Node:
    cluster.run_until(lambda: cluster.leader() is not None)
    return cluster.leader()
