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
from factorio_bridge.models import (
    CheckpointRequest,
    DrillRequest,
    GoalUpdateRequest,
    LlmCallRecord,
    LlmSummary,
    RunMetadataRecord,
    RunMetadataRequest,
    SwarmCommandRecord,
    SwarmCommandRequest,
    SwarmControlState,
    SwarmControlUpdateRequest,
)
from factorio_bridge.sdk import (
    AgentHandle,
    AsyncFactorioClient,
    FactorioAgentClient,
    FactorioApiError,
    FactorioClient,
    SyncAgentHandle,
    SyncFactorioAgentClient,
)

__all__ = [
    "AgentHandle",
    "AlertCoalescer",
    "AsyncFactorioClient",
    "CheckpointRequest",
    "DagPatch",
    "DagPatchError",
    "DagPatchOp",
    "DagPatchRecord",
    "DagSnapshot",
    "DoneRule",
    "DrillRequest",
    "EscalationPacket",
    "EventSink",
    "FactorioAgentClient",
    "FactorioApiError",
    "FactorioClient",
    "GoalUpdateRequest",
    "InvariantRule",
    "LlmCallRecord",
    "LlmSummary",
    "MilestoneDagReconciler",
    "MilestoneNode",
    "MilestoneStatus",
    "RunMetadataRecord",
    "RunMetadataRequest",
    "SqliteEventStore",
    "SwarmCommandRecord",
    "SwarmCommandRequest",
    "SwarmControlState",
    "SwarmControlUpdateRequest",
    "SyncAgentHandle",
    "SyncFactorioAgentClient",
    "WorkerBid",
    "__version__",
]
__version__ = "0.1.0"
