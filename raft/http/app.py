"""Application factory: wires a Node + HttpTransport into a FastAPI app."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI

from raft.core.node import Node
from raft.http.routes import client_router, rpc_router
from raft.http.runtime import NodeRuntime
from raft.http.transport import HttpTransport


def create_app(node: Node, transport: HttpTransport) -> FastAPI:
    runtime = NodeRuntime(node)
    transport.on_reply = runtime.on_reply

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        runtime.start()
        yield
        runtime.stop()

    app = FastAPI(title=f"raft node {node.node_id}", lifespan=lifespan)
    app.state.runtime = runtime
    app.include_router(client_router)
    app.include_router(rpc_router)
    return app
