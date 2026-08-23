from raft.core.messages import LogEntry, RequestVote, RequestVoteReply, Role
from raft.core.node import Node
from tests.cluster import Cluster, RecordingTransport


def make_node(node_id="n1", peers=("n2", "n3"), **kwargs) -> Node:
    return Node(node_id, list(peers), RecordingTransport(), **kwargs)


def test_exactly_one_leader_in_three_node_cluster():
    cluster = Cluster(["n1", "n2", "n3"], seed=1)
    cluster.run_until(lambda: cluster.leader() is not None)
    assert cluster.leader() is not None
    assert len(cluster.leaders()) == 1


def test_leader_elected_with_only_majority_running():
    cluster = Cluster(["n1", "n2", "n3"], seed=2)
    cluster.stop("n3")
    cluster.run_until(lambda: cluster.leader() is not None)
    leader = cluster.leader()
    assert leader is not None
    assert leader.node_id != "n3"


def test_stopping_leader_elects_new_leader_with_higher_term():
    cluster = Cluster(["n1", "n2", "n3"], seed=3)
    cluster.run_until(lambda: cluster.leader() is not None)
    old_leader = cluster.leader()
    old_term = old_leader.current_term
    cluster.stop(old_leader.node_id)

    cluster.run_until(lambda: cluster.leader() is not None)
    new_leader = cluster.leader()
    assert new_leader.node_id != old_leader.node_id
    assert new_leader.current_term > old_term


def test_split_vote_resolves_within_bounded_steps():
    cluster = Cluster(["n1", "n2", "n3", "n4"], seed=42)
    cluster.run_until(lambda: cluster.leader() is not None, timeout=20.0)
    assert cluster.leader() is not None


def test_vote_refused_for_candidate_with_stale_log():
    node = make_node()
    node.log.append(LogEntry(term=5, command="x"))
    request = RequestVote(term=1, candidate_id="n2", last_log_index=0, last_log_term=0)
    reply = node.handle_request_vote(request, now=0.0)
    assert reply.vote_granted is False


def test_at_most_one_vote_per_term():
    node = make_node()
    first = RequestVote(term=1, candidate_id="n2", last_log_index=0, last_log_term=0)
    second = RequestVote(term=1, candidate_id="n3", last_log_index=0, last_log_term=0)

    first_reply = node.handle_request_vote(first, now=0.0)
    second_reply = node.handle_request_vote(second, now=0.0)

    assert first_reply.vote_granted is True
    assert second_reply.vote_granted is False
    assert node.voted_for == "n2"


def test_higher_term_request_vote_forces_leader_to_step_down():
    node = make_node()
    node.role = Role.LEADER
    node.current_term = 3
    node.leader_id = node.node_id

    request = RequestVote(term=5, candidate_id="n2", last_log_index=0, last_log_term=0)
    node.handle_request_vote(request, now=0.0)

    assert node.role is Role.FOLLOWER
    assert node.current_term == 5


def test_stale_term_request_vote_reply_is_ignored():
    node = make_node()
    node.role = Role.CANDIDATE
    node.current_term = 5
    node.votes = {node.node_id}

    stale_reply = RequestVoteReply(term=4, vote_granted=True)
    node.handle_request_vote_reply("n2", stale_reply, now=0.0)

    assert node.role is Role.CANDIDATE
    assert node.votes == {node.node_id}


def test_heartbeats_suppress_followers_election_timeout():
    cluster = Cluster(["n1", "n2", "n3"], seed=7)
    cluster.run_until(lambda: cluster.leader() is not None)
    leader_id = cluster.leader().node_id
    term = cluster.leader().current_term

    for _ in range(100):
        cluster.step()

    assert cluster.leader().node_id == leader_id
    assert cluster.leader().current_term == term
    for node_id in cluster.ids:
        if node_id != leader_id:
            assert cluster.nodes[node_id].role is Role.FOLLOWER
