from __future__ import annotations

from typing import Annotated

from fastapi import Depends, HTTPException, Request

from raft.http.runtime import NodeRuntime


def get_runtime(request: Request) -> NodeRuntime:
    return request.app.state.runtime


RuntimeDep = Annotated[NodeRuntime, Depends(get_runtime)]


def require_not_partitioned(runtime: RuntimeDep) -> None:
    if runtime.partitioned:
        raise HTTPException(status_code=503, detail="Partitioned")
