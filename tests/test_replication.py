from raft.core.messages import AppendEntries, AppendEntriesReply, LogEntry, Role
from raft.core.node import Node
from tests.cluster import Cluster, RecordingTransport, elect_leader


def make_leader(node_id="n1", peers=("n2", "n3"), term=1) -> Node:
    node = Node(node_id, list(peers), RecordingTransport())
    node.current_term = term
    node.role = Role.LEADER
    node.leader_id = node_id
    node.next_index = {p: node.log.last_index + 1 for p in peers}
    node.match_index = {p: 0 for p in peers}
    return node


def test_two_commands_replicate_and_commit_on_all_nodes_in_order():
    cluster = Cluster(["n1", "n2", "n3"], seed=1)
    leader = elect_leader(cluster)

    assert leader.client_request("cmd1", cluster.now) is True
    assert leader.client_request("cmd2", cluster.now) is True

    cluster.run_until(
        lambda: all(cluster.committed(nid) == ["cmd1", "cmd2"] for nid in cluster.ids)
    )
    assert cluster.logs_equal()


def test_client_request_on_follower_returns_false():
    cluster = Cluster(["n1", "n2", "n3"], seed=1)
    leader = elect_leader(cluster)
    follower_id = next(nid for nid in cluster.ids if nid != leader.node_id)

    assert cluster.nodes[follower_id].client_request("cmd1", cluster.now) is False


def test_partitioned_node_catches_up_after_heal():
    cluster = Cluster(["n1", "n2", "n3"], seed=1)
    leader = elect_leader(cluster)
    late_id = next(nid for nid in cluster.ids if nid != leader.node_id)

    cluster.partition(late_id)
    leader.client_request("cmd1", cluster.now)
    leader.client_request("cmd2", cluster.now)
    cluster.run_until(lambda: cluster.committed(leader.node_id) == ["cmd1", "cmd2"])
    assert cluster.committed(late_id) == []

    cluster.heal(late_id)
    cluster.run_until(lambda: cluster.committed(late_id) == ["cmd1", "cmd2"])
    assert cluster.logs_equal()


def test_follower_with_conflicting_tail_gets_truncated_and_repaired():
    leader = make_leader(term=3)
    leader.log.append(LogEntry(term=1, command="a"), LogEntry(term=1, command="b"))
    leader.next_index["n2"] = leader.log.last_index + 1
    leader.match_index["n2"] = leader.log.last_index

    follower = Node("n2", ["n1", "n3"], RecordingTransport())
    follower.current_term = 3
    follower.log.append(
        LogEntry(term=1, command="a"), LogEntry(term=2, command="stale")
    )

    leader.log.append(LogEntry(term=3, command="c"))
    leader.next_index["n2"] = 2

    request = AppendEntries(
        term=leader.current_term,
        leader_id=leader.node_id,
        prev_log_index=1,
        prev_log_term=leader.log.term_at(1),
        entries=leader.log.entries_from(2),
        leader_commit=leader.commit_index,
    )
    reply = follower.handle_append_entries(request, now=0.0)

    assert reply.success is True
    assert list(follower.log) == list(leader.log)


def test_duplicate_append_entries_is_idempotent():
    follower = Node("n2", ["n1", "n3"], RecordingTransport())
    follower.current_term = 1
    follower.log.append(LogEntry(term=1, command="a"), LogEntry(term=1, command="b"))

    replay = AppendEntries(
        term=1,
        leader_id="n1",
        prev_log_index=0,
        prev_log_term=0,
        entries=(LogEntry(term=1, command="a"), LogEntry(term=1, command="b")),
        leader_commit=0,
    )
    reply = follower.handle_append_entries(replay, now=0.0)

    assert reply.success is True
    assert [e.command for e in follower.log] == ["a", "b"]


def test_follower_commit_index_never_exceeds_leader_commit():
    follower = Node("n2", ["n1", "n3"], RecordingTransport())
    follower.current_term = 1
    entries = (
        LogEntry(term=1, command="a"),
        LogEntry(term=1, command="b"),
        LogEntry(term=1, command="c"),
    )
    request = AppendEntries(
        term=1,
        leader_id="n1",
        prev_log_index=0,
        prev_log_term=0,
        entries=entries,
        leader_commit=1,
    )

    follower.handle_append_entries(request, now=0.0)

    assert follower.commit_index == 1


def test_conflict_hint_points_past_short_log():
    follower = Node("n2", ["n1", "n3"], RecordingTransport())
    follower.current_term = 1
    follower.log.append(LogEntry(term=1, command="a"))

    request = AppendEntries(
        term=1,
        leader_id="n1",
        prev_log_index=5,
        prev_log_term=1,
        entries=(),
        leader_commit=0,
    )
    reply = follower.handle_append_entries(request, now=0.0)

    assert reply.success is False
    assert reply.conflict_index == 2


def test_conflict_hint_skips_whole_conflicting_term():
    follower = Node("n2", ["n1", "n3"], RecordingTransport())
    follower.current_term = 4
    follower.log.append(
        LogEntry(term=1, command="a"),
        LogEntry(term=2, command="x"),
        LogEntry(term=2, command="y"),
        LogEntry(term=2, command="z"),
    )

    request = AppendEntries(
        term=4,
        leader_id="n1",
        prev_log_index=4,
        prev_log_term=3,
        entries=(),
        leader_commit=0,
    )
    reply = follower.handle_append_entries(request, now=0.0)

    assert reply.success is False
    assert reply.conflict_index == 2


def test_leader_jumps_next_index_to_conflict_hint():
    leader = make_leader(term=5)
    for i in range(5):
        leader.log.append(LogEntry(term=5, command=f"c{i}"))
    leader.next_index["n2"] = 6

    reply = AppendEntriesReply(term=5, success=False, match_index=0, conflict_index=2)
    leader.handle_append_entries_reply("n2", reply, now=0.0)

    assert leader.next_index["n2"] == 2
    sent = leader.transport.sent
    assert sent and sent[-1][0] == "n2"
    assert sent[-1][1].prev_log_index == 1


def test_stale_conflict_hint_never_moves_next_index_forward():
    leader = make_leader(term=5)
    leader.log.append(LogEntry(term=5, command="a"))
    leader.next_index["n2"] = 2

    reply = AppendEntriesReply(term=5, success=False, match_index=0, conflict_index=9)
    leader.handle_append_entries_reply("n2", reply, now=0.0)

    assert leader.next_index["n2"] == 1


def test_stale_term_append_entries_reply_does_not_move_match_index():
    leader = make_leader(term=5)
    leader.log.append(LogEntry(term=5, command="a"))
    leader.next_index["n2"] = leader.log.last_index + 1

    stale_reply = AppendEntriesReply(term=4, success=True, match_index=1)
    leader.handle_append_entries_reply("n2", stale_reply, now=0.0)

    assert leader.match_index["n2"] == 0
    assert leader.commit_index == 0
