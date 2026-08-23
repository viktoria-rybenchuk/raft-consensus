from raft.core.messages import LogEntry, Role
from raft.core.node import Node
from tests.cluster import Cluster, RecordingTransport, elect_leader


def current_leader(cluster: Cluster):
    leaders = cluster.leaders()
    return max(leaders, key=lambda n: n.current_term, default=None)


def test_partitioned_leader_never_commits_new_leader_does_and_old_leader_catches_up():
    cluster = Cluster(["n1", "n2", "n3"], seed=1)
    old_leader = elect_leader(cluster)
    majority_ids = [nid for nid in cluster.ids if nid != old_leader.node_id]

    cluster.partition(old_leader.node_id)
    old_leader.client_request("stale_cmd", cluster.now)
    cluster.step()
    cluster.step()
    assert old_leader.commit_index == 0

    def majority_leader():
        candidates = [
            cluster.nodes[nid]
            for nid in majority_ids
            if cluster.nodes[nid].role is Role.LEADER
        ]
        assert len(candidates) <= 1, "two leaders within the connected majority"
        return candidates[0] if candidates else None

    cluster.run_until(lambda: majority_leader() is not None)
    new_leader = majority_leader()
    assert new_leader.node_id in majority_ids
    assert new_leader.current_term > old_leader.current_term

    new_leader.client_request("cmd1", cluster.now)
    cluster.run_until(lambda: cluster.committed(new_leader.node_id) == ["cmd1"])
    assert old_leader.commit_index == 0

    cluster.heal(old_leader.node_id)
    cluster.run_until(
        lambda: cluster.nodes[old_leader.node_id].role is Role.FOLLOWER
        and cluster.logs_equal()
    )
    assert old_leader.current_term >= new_leader.current_term
    assert cluster.committed(old_leader.node_id) == ["cmd1"]
    assert "stale_cmd" not in [e.command for e in cluster.nodes[old_leader.node_id].log]


def test_figure_8_old_term_entry_not_committed_by_majority_count_alone():
    leader = Node("n1", ["n2", "n3"], RecordingTransport())
    leader.current_term = 2
    leader.role = Role.LEADER
    leader.leader_id = "n1"
    leader.log.append(LogEntry(term=1, command="old_term_entry"))
    leader.next_index = {"n2": 2, "n3": 2}
    leader.match_index = {"n2": 1, "n3": 0}

    leader._advance_commit_index()
    assert leader.commit_index == 0

    leader.log.append(LogEntry(term=2, command="current_term_entry"))
    leader.match_index["n2"] = 2

    leader._advance_commit_index()
    assert leader.commit_index == 2


def test_committed_entries_survive_a_leader_change():
    cluster = Cluster(["n1", "n2", "n3"], seed=2, drop_rate=0.1)
    committed_prefix: list = []

    for round_num in range(4):
        cmd = f"cmd{round_num}"

        def submit_and_wait_committed():
            leader = current_leader(cluster)
            if leader is None:
                return False
            if cmd not in [e.command for e in leader.log]:
                leader.client_request(cmd, cluster.now)
            return cmd in cluster.committed(leader.node_id)

        cluster.run_until(submit_and_wait_committed, timeout=20.0)
        leader = current_leader(cluster)
        new_committed = cluster.committed(leader.node_id)
        assert new_committed[: len(committed_prefix)] == committed_prefix
        for node_id in cluster.ids:
            node_committed = cluster.committed(node_id)
            assert node_committed == new_committed[: len(node_committed)]
        committed_prefix = new_committed

        cluster.stop(leader.node_id)
        cluster.run_until(
            lambda: current_leader(cluster) is not None
            and current_leader(cluster).node_id != leader.node_id,
            timeout=20.0,
        )
        cluster.start(leader.node_id)
        cluster.run_until(
            lambda: cluster.committed(leader.node_id) == committed_prefix,
            timeout=20.0,
        )

    assert committed_prefix == [f"cmd{i}" for i in range(4)]


def test_figure_8_full_scenario_majority_replicated_old_entry_is_overwritten():
    cluster = Cluster(["n1", "n2", "n3", "n4", "n5"], seed=3)
    n1, n5 = cluster.nodes["n1"], cluster.nodes["n5"]

    cluster.force_election("n1")
    cluster.run_until(lambda: n1.role is Role.LEADER)
    for node_id in ("n3", "n4", "n5"):
        cluster.partition(node_id)
    n1.client_request("old", cluster.now)
    cluster.run_until(lambda: cluster.nodes["n2"].log.last_index == 1)
    assert n1.commit_index == 0
    cluster.stop("n1")
    cluster.partition("n1")

    for node_id in ("n3", "n4", "n5"):
        cluster.heal(node_id)
    cluster.force_election("n5")
    cluster.run_until(lambda: n5.role is Role.LEADER)
    cluster.partition("n5")
    n5.client_request("rival", cluster.now)
    cluster.stop("n5")
    assert [e.command for e in n5.log] == ["rival"]

    cluster.start("n1")
    cluster.heal("n1")
    cluster.force_election("n1")
    cluster.run_until(
        lambda: n1.role is Role.LEADER
        and all(cluster.nodes[nid].log.last_index == 1 for nid in ("n2", "n3", "n4")),
        timeout=20.0,
    )
    assert all(cluster.nodes[nid].commit_index == 0 for nid in cluster.ids)

    cluster.partition("n1")
    cluster.start("n5")
    cluster.heal("n5")
    cluster.force_election("n5")
    cluster.run_until(
        lambda: n5.role is Role.LEADER and n5.current_term > n1.current_term,
        timeout=20.0,
    )
    n5.client_request("new", cluster.now)
    cluster.run_until(lambda: cluster.committed("n5") == ["rival", "new"], timeout=20.0)

    cluster.heal("n1")
    cluster.run_until(
        lambda: n1.role is Role.FOLLOWER and cluster.logs_equal(), timeout=20.0
    )
    assert cluster.committed("n1") == ["rival", "new"]
    for node in cluster.nodes.values():
        assert "old" not in [e.command for e in node.log]
