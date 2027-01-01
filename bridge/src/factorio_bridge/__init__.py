"""Factorio 2.1 single-writer RCON bridge broker, observability event bus, and HTTP SDK."""

from __future__ import annotations

from factorio_bridge.alerts import AlertCoalescer
from factorio_bridge.dag import (
    DagPatch,
    DagPatchError,
    DagPatchOp,
    DagPatchRecord,
    DagSnapshot,
    DoneRule,
    EscalationPacket,
    InvariantRule,
    MilestoneDagReconciler,
    MilestoneNode,
    MilestoneStatus,
    WorkerBid,
)
from factorio_bridge.event_store import EventSink, SqliteEventStore
from factorio_bridge.sdk import (
    AgentHandle,
    FactorioAgentClient,
    FactorioApiError,
    SyncAgentHandle,
    SyncFactorioAgentClient,
)

__all__ = [
    "AgentHandle",
    "AlertCoalescer",
    "DagPatch",
    "DagPatchError",
    "DagPatchOp",
    "DagPatchRecord",
    "DagSnapshot",
    "DoneRule",
    "EscalationPacket",
    "EventSink",
    "FactorioAgentClient",
    "FactorioApiError",
    "InvariantRule",
    "MilestoneDagReconciler",
    "MilestoneNode",
    "MilestoneStatus",
    "SqliteEventStore",
    "SyncAgentHandle",
    "SyncFactorioAgentClient",
    "WorkerBid",
    "__version__",
]
__version__ = "0.1.0"
