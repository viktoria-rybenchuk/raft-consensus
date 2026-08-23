from __future__ import annotations

from typing import Any

from pydantic import BaseModel


class ClientCommand(BaseModel):
    command: Any


class PartitionToggle(BaseModel):
    partitioned: bool
