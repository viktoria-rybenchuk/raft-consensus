from __future__ import annotations

import subprocess
import sys
import time
from typing import Any

import httpx

BASE_PORT = 8100
NODE_IDS = ["n1", "n2", "n3"]
POLL_INTERVAL = 0.1
POLL_TIMEOUT = 10.0
REQUEST_TIMEOUT = 1.0
ACCEPTED = 202
NOT_A_LEADER = 409

UNCOMMITTED_SETTLE_TIME = 0.5


def node_url(node_id: str) -> str:
    port = BASE_PORT + NODE_IDS.index(node_id)
    return f"http://127.0.0.1:{port}"


def request(method: str, url: str, body: dict | None = None) -> tuple[int, Any]:
    response = httpx.request(method, url, json=body, timeout=REQUEST_TIMEOUT)
    return response.status_code, response.json()


def get_status(node_id: str) -> dict | None:
    try:
        _, payload = request("GET", node_url(node_id) + "/")
        return payload
    except (httpx.ConnectError, httpx.TimeoutException):
        return None


def submit_command(node_id: str, command: str) -> int:
    code, _ = request("POST", node_url(node_id) + "/", {"command": command})
    return code


def set_partitioned(node_id: str, partitioned: bool) -> None:
    request("POST", node_url(node_id) + "/partition", {"partitioned": partitioned})


def poll_until(predicate, timeout: float = POLL_TIMEOUT):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(POLL_INTERVAL)
    raise TimeoutError(f"condition not met within {timeout}s")


class Step:
    """Context manager that prints PASS/FAIL for one numbered scenario step."""

    def __init__(self, number: int, description: str):
        self.number = number
        self.description = description

    def __enter__(self):
        print(f"[{self.number}] {self.description} ... ", end="", flush=True)
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is None:
            print("PASS")
            return False
        print(f"FAIL ({exc})")
        return False


def spawn_node(node_id: str, peer_ids: list[str]) -> subprocess.Popen:
    args = [
        sys.executable,
        "-m",
        "raft",
        "--id",
        node_id,
        "--port",
        str(BASE_PORT + NODE_IDS.index(node_id)),
    ]
    for peer_id in peer_ids:
        args += ["--peer", f"{peer_id}={node_url(peer_id)}"]
    return subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def find_leader_among(node_ids: list[str], min_term: int = 0) -> str | None:
    for node_id in node_ids:
        status = get_status(node_id)
        if status and status["role"] == "leader" and status["term"] >= min_term:
            return node_id
    return None


def committed_commands(status: dict) -> list[str]:
    return [entry["command"] for entry in status["log"][: status["commit_index"]]]


def commit_index_reached(node_ids: list[str], target: int) -> bool:
    for node_id in node_ids:
        status = get_status(node_id)
        if not status or status["commit_index"] < target:
            return False
    return True


def start_initial_cluster(procs: dict[str, subprocess.Popen]) -> str:
    for node_id in ("n1", "n2"):
        procs[node_id] = spawn_node(node_id, [i for i in NODE_IDS if i != node_id])
    return poll_until(lambda: find_leader_among(["n1", "n2"]))


def commit_via(
    leader_id: str, commands: list[str], target_commit_index: int, voters: list[str]
) -> None:
    for command in commands:
        code = submit_command(leader_id, command)
        assert code == ACCEPTED, f"expected {ACCEPTED}, got {code}"
    poll_until(lambda: commit_index_reached(voters, target_commit_index))


def start_and_wait_for_catch_up(
    procs: dict[str, subprocess.Popen], node_id: str, caught_up_commands: list[str]
) -> None:
    procs[node_id] = spawn_node(node_id, [i for i in NODE_IDS if i != node_id])

    def caught_up() -> bool:
        status = get_status(node_id)
        if not status:
            return False
        replicated = [e["command"] for e in status["log"]]
        return replicated[: len(caught_up_commands)] == caught_up_commands

    poll_until(caught_up)


def partition_leader_and_wait_for_new(leader_id: str) -> tuple[str, list[str]]:
    old_term = get_status(leader_id)["term"]
    set_partitioned(leader_id, True)
    others = [i for i in NODE_IDS if i != leader_id]
    new_leader_id = poll_until(lambda: find_leader_among(others, min_term=old_term + 1))
    return new_leader_id, others


def assert_never_committed(command: str, node_ids: list[str]) -> None:
    time.sleep(UNCOMMITTED_SETTLE_TIME)
    for node_id in node_ids:
        status = get_status(node_id)
        if status:
            assert command not in committed_commands(
                status
            ), f"{node_id} committed {command}"


def heal_and_wait_for_convergence(old_leader_id: str, expected_log: list[str]) -> None:
    set_partitioned(old_leader_id, False)

    def converged() -> bool:
        statuses = [get_status(node_id) for node_id in NODE_IDS]
        if any(status is None for status in statuses):
            return False
        if any(
            status["role"] == "leader" and status["id"] == old_leader_id
            for status in statuses
        ):
            return False
        logs = [[e["command"] for e in status["log"]] for status in statuses]
        return all(log == expected_log for log in logs)

    poll_until(converged)


def main() -> int:
    procs: dict[str, subprocess.Popen] = {}
    ok = True
    try:
        with Step(1, "start n1, n2; wait for a leader"):
            leader_id = start_initial_cluster(procs)

        with Step(2, "commit msg1, msg2 via the leader"):
            commit_via(
                leader_id, ["msg1", "msg2"], target_commit_index=2, voters=["n1", "n2"]
            )

        with Step(3, "start n3; wait for it to catch up"):
            start_and_wait_for_catch_up(procs, "n3", ["msg1", "msg2"])

        old_leader_id = leader_id
        with Step(4, "partition the old leader; wait for a new leader"):
            new_leader_id, others = partition_leader_and_wait_for_new(old_leader_id)

        with Step(5, "commit msg3, msg4 via the new leader"):
            commit_via(
                new_leader_id, ["msg3", "msg4"], target_commit_index=4, voters=others
            )

        with Step(6, "msg5 via the old (partitioned) leader is never committed"):
            code = submit_command(old_leader_id, "msg5")
            assert code in (ACCEPTED, NOT_A_LEADER), f"unexpected status {code}"
            assert_never_committed("msg5", NODE_IDS)

        with Step(7, "heal the partition; logs converge"):
            heal_and_wait_for_convergence(
                old_leader_id, ["msg1", "msg2", "msg3", "msg4"]
            )

        print("\nAll steps passed.")
    except Exception as exc:  # noqa: BLE001 - top-level scenario failure
        print(f"\nSelf-test failed: {exc}")
        ok = False
    finally:
        for proc in procs.values():
            proc.kill()
            proc.wait()

    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
