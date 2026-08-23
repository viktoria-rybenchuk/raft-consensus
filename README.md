# Raft Consensus

A from-scratch implementation of Raft — leader election, log replication,
and safety, following the Raft paper (§§1-5: https://raft.github.io/raft.pdf).
Kept intentionally small: a static peer list, everything in memory (no
persistence), and plain HTTP for both node-to-node RPCs and the client API.

## Architecture

```
raft/
├── core/       # Raft logic itself — no I/O, no clocks, no frameworks
├── http/       # the HTTP adapter: routes, transport, runtime wiring
└── __main__.py # CLI entry point; `python -m raft`
```

The `Node` itself doesn't know HTTP exists — it only talks to a `Transport`
Protocol (`send(target, message)`) and gets ticked forward by
`check_timers(now)`. That's what lets the exact same class run against an
in-memory bus in tests and against real `HttpTransport` sockets in
production.

## Running a cluster

Each node is its own process, and peers are just a static list you pass in:

```bash
python -m raft --id n1 --port 8001 --peer n2=http://127.0.0.1:8002 --peer n3=http://127.0.0.1:8003
python -m raft --id n2 --port 8002 --peer n1=http://127.0.0.1:8001 --peer n3=http://127.0.0.1:8003
python -m raft --id n3 --port 8003 --peer n1=http://127.0.0.1:8001 --peer n2=http://127.0.0.1:8002
```

Talk to any node over the client API:

```bash
# status: role, term, leader, log, commit_index
curl http://127.0.0.1:8001/

# 202 if this node is leader, else 409 NotALeader
curl -X POST http://127.0.0.1:8001/ -H 'Content-Type: application/json' -d '{"command": "x=1"}'
```

There's also a test-only partition hook — it cuts `/raft/*` traffic in both
directions while leaving the client API up, so you can watch a partitioned
leader keep accepting commands it will never actually commit:

```bash
curl -X POST http://127.0.0.1:8001/partition -H 'Content-Type: application/json' -d '{"partitioned": true}'
```

## Tests

```bash
pip install -e '.[dev]'
pytest
```

`tests/cluster.py` gives the test suite a simulated-time harness
(`MemoryTransport` + `Cluster`), so election/replication/safety tests run
deterministically and instantly — no real sockets, no sleeping.

## Acceptance self-test

`scripts/cluster_selftest.py` spins up three real `python -m raft`
subprocesses and walks them through the whole story over HTTP: elect a
leader, commit some entries, bring up a lagging node and watch it catch up,
partition the leader, elect a new one, commit through it, confirm the old
leader's command never actually lands, heal the partition, and check that
every log converges. It prints PASS/FAIL as it goes:

```bash
python scripts/cluster_selftest.py
```
