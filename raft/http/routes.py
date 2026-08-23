from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status

from raft.core.messages import (
    AppendEntries,
    AppendEntriesReply,
    RequestVote,
    RequestVoteReply,
)
from raft.http.dependencies import RuntimeDep, require_not_partitioned
from raft.http.schemas import ClientCommand, PartitionToggle

client_router = APIRouter(tags=["client"])
rpc_router = APIRouter(
    prefix="/raft",
    tags=["rpc"],
    dependencies=[Depends(require_not_partitioned)],
)


@client_router.get("/")
def get_status(runtime: RuntimeDep) -> dict:
    return runtime.status()


@client_router.post("/", status_code=status.HTTP_202_ACCEPTED)
def submit_command(body: ClientCommand, runtime: RuntimeDep) -> dict:
    accepted, leader_id = runtime.submit(body.command)
    if not accepted:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"error": "NotALeader", "leader_id": leader_id},
        )
    return {"accepted": True}


@client_router.post("/partition")
def set_partition(body: PartitionToggle, runtime: RuntimeDep) -> dict:
    runtime.partitioned = body.partitioned
    return {"partitioned": runtime.partitioned}


@rpc_router.post("/request_vote")
def request_vote(body: RequestVote, runtime: RuntimeDep) -> RequestVoteReply:
    return runtime.handle_request_vote(body)


@rpc_router.post("/append_entries")
def append_entries(body: AppendEntries, runtime: RuntimeDep) -> AppendEntriesReply:
    return runtime.handle_append_entries(body)
