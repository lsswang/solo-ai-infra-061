"""Substation telemetry domain: interval alarm state + operation ticket desk.

Two halves:

* ``IntervalMonitor`` aggregates the engine's stream frames into a per-bay
  (间隔) alarm state.  A differential trip (差动跳闸) seen in the telemetry
  immediately flips that bay to ``FAULT_LOCK`` (故障闭锁待查).  Because the
  engine dedupes by sequence, two alarms landing in the same millisecond but
  carrying distinct sequences are both ingested here -- the differential trip
  is never swallowed by the preceding over-current alarm.

* ``TicketDesk`` (倒闸操作票务台) issues operation tickets (操作票) after
  checking three gates for the requested bay:

    1. interval fault lock            (telemetry differential trip)
    2. 五防 interlock prohibition      (five-prevention locking)
    3. current-duty dispatcher quota   (签发配额)

  A ticket is issued only when the bay is calm, not interlocked, and the
  requesting dispatcher still holds quota.  Another dispatcher whose quota is
  sufficient, asking for an un-locked bay, is issued normally even while a
  peer's quota is exhausted.  Issued tickets are frozen (immutable) and kept
  read-only on file (留底/定格).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from .records import Frame


class IntervalState(str, Enum):
    NORMAL = "normal"
    OVERCURRENT_ALARM = "overcurrent_alarm"
    FAULT_LOCK = "fault_lock"      # 故障闭锁待查


# Telemetry "kind" classification.  Substring matching keeps it tolerant of
# slight naming drift in the feeder's payloads.
_DIFFERENTIAL_KEYS = ("differential", "diff_trip", "差动")
_OVERCURRENT_KEYS = ("overcurrent", "over_current", "过流")
_CLEAR_KEYS = ("normal", "clear", "平安", "恢复")


def classify_kind(kind: str) -> str:
    k = (kind or "").lower()
    for key in _DIFFERENTIAL_KEYS:
        if key in k:
            return "differential"
    for key in _OVERCURRENT_KEYS:
        if key in k:
            return "overcurrent"
    for key in _CLEAR_KEYS:
        if key in k:
            return "clear"
    return "other"


@dataclass(slots=True)
class TelemetryEvent:
    seq: int | None
    ts_ms: int
    bay: str
    kind: str          # normalized: differential | overcurrent | clear | other
    raw_kind: str


def event_from_frame(frame: Frame) -> TelemetryEvent | None:
    """Extract a telemetry event from a parsed frame; None if not telemetry."""
    fields = frame.fields
    if not fields:
        return None
    bay = fields.get("dev") or fields.get("bay") or fields.get("interval")
    if not bay:
        return None
    try:
        ts_ms = int(fields.get("ts", "0"))
    except ValueError:
        ts_ms = 0
    raw_kind = fields.get("kind", "")
    return TelemetryEvent(
        seq=frame.seq,
        ts_ms=ts_ms,
        bay=bay,
        kind=classify_kind(raw_kind),
        raw_kind=raw_kind,
    )


@dataclass(slots=True)
class IntervalView:
    """Immutable snapshot of one bay's aggregate alarm state."""
    bay: str
    state: IntervalState
    version: int
    last_ts_ms: int
    differential_count: int
    overcurrent_count: int
    events_seen: int    # dedup-safe: counted after engine dedupe


class IntervalMonitor:
    """Aggregate relocated stream frames into per-bay alarm state."""

    def __init__(self) -> None:
        self._state: dict[str, IntervalState] = {}
        self._ver: dict[str, int] = {}
        self._last_ts: dict[str, int] = {}
        self._diff: dict[str, int] = {}
        self._over: dict[str, int] = {}
        self._events: dict[str, int] = {}
        self.state = self._state  # expose for simple introspection

    def ingest(self, event: TelemetryEvent) -> IntervalView:
        bay = event.bay
        prev = self._state.get(bay, IntervalState.NORMAL)
        # A differential trip always escalates to fault lock, regardless of
        # what preceded it in the same millisecond.
        if event.kind == "differential":
            new = IntervalState.FAULT_LOCK
            self._diff[bay] = self._diff.get(bay, 0) + 1
        elif event.kind == "overcurrent":
            self._over[bay] = self._over.get(bay, 0) + 1
            # An over-current alarm does not by itself lift a fault lock;
            # without a lock it raises an (still blocking) alarm state.
            new = prev if prev == IntervalState.FAULT_LOCK else IntervalState.OVERCURRENT_ALARM
        elif event.kind == "clear":
            new = IntervalState.NORMAL
        else:
            new = prev
        self._events[bay] = self._events.get(bay, 0) + 1
        self._last_ts[bay] = event.ts_ms
        if new != prev or bay not in self._ver:
            self._ver[bay] = self._ver.get(bay, 0) + 1
        self._state[bay] = new
        return self.view(bay)

    def ingest_frame(self, frame: Frame) -> IntervalView | None:
        event = event_from_frame(frame)
        if event is None:
            return None
        return self.ingest(event)

    def view(self, bay: str) -> IntervalView:
        return IntervalView(
            bay=bay,
            state=self._state.get(bay, IntervalState.NORMAL),
            version=self._ver.get(bay, 0),
            last_ts_ms=self._last_ts.get(bay, 0),
            differential_count=self._diff.get(bay, 0),
            overcurrent_count=self._over.get(bay, 0),
            events_seen=self._events.get(bay, 0),
        )

    def is_blocked(self, bay: str) -> bool:
        """Telemetry gate: any non-calm interval state blocks ticketing."""
        return self._state.get(bay, IntervalState.NORMAL) != IntervalState.NORMAL

    def current_version(self, bay: str) -> int:
        return self._ver.get(bay, 0)


# ----------------------------------------------------------------------
# Ticket desk
# ----------------------------------------------------------------------
class RejectReason(str, Enum):
    NONE = "none"
    INTERVAL_ALARM = "interval_alarm"             # telemetry alarm (overcurrent)
    INTERVAL_FAULT_LOCK = "interval_fault_lock"   # telemetry differential trip
    FIVE_PREVENTION_LOCK = "five_prevention_lock"  # 五防闭锁
    QUOTA_EXHAUSTED = "quota_exhausted"            # 签发配额归零
    STALE_VIEW = "stale_view"                      # 读旧版滞后


@dataclass(frozen=True, slots=True)
class OperationTicket:
    """An issued 操作票 -- frozen, read-only, archival."""
    ticket_id: int
    bay: str
    dispatcher: str
    sequence_at_issue: int | None
    interval_state_at_issue: IntervalState


@dataclass(slots=True)
class TicketRequest:
    bay: str
    dispatcher: str
    note: str = ""


@dataclass(slots=True)
class TicketResult:
    issued: bool
    reason: RejectReason
    ticket: OperationTicket | None
    used_view: IntervalView
    stale_read: bool = False


class TicketDesk:
    """Issue operation tickets gated on telemetry, 五防 interlock, and quota."""

    def __init__(
        self,
        monitor: IntervalMonitor,
        *,
        five_prevention: dict[str, bool] | None = None,
        quotas: dict[str, int] | None = None,
    ) -> None:
        self._monitor = monitor
        # bay -> True means a 五防闭锁禁令 is active (ticket prohibited).
        self._five_prevention = dict(five_prevention or {})
        # dispatcher -> remaining issuance quota.
        self._quotas = dict(quotas or {})
        self._ticket_seq = 0
        self._archive: list[OperationTicket] = []

    # -- administrative setters (used by the console / tests) ----------
    def set_five_prevention(self, bay: str, locked: bool) -> None:
        self._five_prevention[bay] = locked

    def set_quota(self, dispatcher: str, quota: int) -> None:
        self._quotas[dispatcher] = max(0, quota)

    def quota(self, dispatcher: str) -> int:
        return self._quotas.get(dispatcher, 0)

    @property
    def archive(self) -> tuple[OperationTicket, ...]:
        return tuple(self._archive)

    # -- decision ------------------------------------------------------
    def request(
        self, req: TicketRequest, view: IntervalView | None = None
    ) -> TicketResult:
        """Evaluate a ticket request.

        ``view`` lets a caller present a (possibly stale) snapshot.  If it
        lags the monitor's live version, the desk refuses to trust it and
        re-reads the current state -- so a ticket can never be issued on the
        strength of an outdated "calm" reading (读旧版滞后).
        """
        live = self._monitor.view(req.bay)
        stale = False
        if view is not None:
            if view.version != live.version or view.state != live.state:
                stale = True
            live = self._monitor.view(req.bay)  # always re-read live

        # Gate 1: telemetry interval state must be calm. A differential trip
        # (FAULT_LOCK) or an outstanding over-current alarm both block.
        if live.state != IntervalState.NORMAL:
            return TicketResult(
                issued=False,
                reason=(
                    RejectReason.INTERVAL_FAULT_LOCK
                    if live.state == IntervalState.FAULT_LOCK
                    else RejectReason.INTERVAL_ALARM
                ),
                ticket=None,
                used_view=live,
                stale_read=stale,
            )

        # Gate 2: 五防闭锁禁令.
        if self._five_prevention.get(req.bay, False):
            return TicketResult(
                issued=False,
                reason=RejectReason.FIVE_PREVENTION_LOCK,
                ticket=None,
                used_view=live,
                stale_read=stale,
            )

        # Gate 3: dispatcher issuance quota.
        if self._quotas.get(req.dispatcher, 0) <= 0:
            return TicketResult(
                issued=False,
                reason=RejectReason.QUOTA_EXHAUSTED,
                ticket=None,
                used_view=live,
                stale_read=stale,
            )

        # Issue: decrement quota and freeze an immutable, archival ticket.
        self._quotas[req.dispatcher] -= 1
        self._ticket_seq += 1
        ticket = OperationTicket(
            ticket_id=self._ticket_seq,
            bay=req.bay,
            dispatcher=req.dispatcher,
            sequence_at_issue=self._monitor.view(req.bay).version,
            interval_state_at_issue=live.state,
        )
        self._archive.append(ticket)
        return TicketResult(
            issued=True,
            reason=RejectReason.NONE,
            ticket=ticket,
            used_view=live,
            stale_read=stale,
        )
