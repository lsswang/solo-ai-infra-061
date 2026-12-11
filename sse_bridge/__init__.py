"""Substation SSE reconnect bridge.

Reconnect-aware line/record engine for multi-line event streams plus the
substation interval-alarm and operation-ticket domain.
"""

from .dedupe import (
    DedupeIndex,
    ExactSeqSet,
    IntervalIndex,
    SlidingWindowSet,
)
from .domain import (
    IntervalMonitor,
    IntervalState,
    IntervalView,
    OperationTicket,
    RejectReason,
    TelemetryEvent,
    TicketDesk,
    TicketRequest,
    TicketResult,
    event_from_frame,
)
from .engine import ReconnectEngine, StreamStats, auto_dedupe, rss_bytes
from .parser import LineSplitter
from .records import Frame, FrameParser

__all__ = [
    "DedupeIndex",
    "ExactSeqSet",
    "IntervalIndex",
    "SlidingWindowSet",
    "IntervalMonitor",
    "IntervalState",
    "IntervalView",
    "OperationTicket",
    "RejectReason",
    "TelemetryEvent",
    "TicketDesk",
    "TicketRequest",
    "TicketResult",
    "event_from_frame",
    "ReconnectEngine",
    "StreamStats",
    "auto_dedupe",
    "rss_bytes",
    "LineSplitter",
    "Frame",
    "FrameParser",
]
