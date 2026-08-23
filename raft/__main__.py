from __future__ import annotations

import argparse
import logging
import sys

import uvicorn

from raft.core.node import Node
from raft.http.app import create_app
from raft.http.transport import HttpTransport

logger = logging.getLogger("raft")


def parse_peer(spec: str) -> tuple[str, str]:
    node_id, _, url = spec.partition("=")
    if not node_id or not url:
        raise argparse.ArgumentTypeError(
            f"expected --peer id=http://host:port, got {spec!r}"
        )
    return node_id, url


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run a single Raft node.")
    parser.add_argument("--id", required=True, help="this node's id")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument(
        "--peer",
        action="append",
        default=[],
        metavar="id=url",
        help="a peer's id and base URL; repeat for each peer",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    peer_urls = dict(parse_peer(spec) for spec in args.peer)
    peers = list(peer_urls)

    transport = HttpTransport(peer_urls)
    node = Node(args.id, peers, transport)
    app = create_app(node, transport)

    logger.info(
        "raft node %r listening on %s:%s (peers: %s)",
        args.id,
        args.host,
        args.port,
        peers,
    )
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
