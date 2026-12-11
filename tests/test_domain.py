"""Interval monitor + operation ticket desk behavior."""

from __future__ import annotations

import pytest

from sse_bridge.domain import (
    IntervalMonitor,
    IntervalState,
    RejectReason,
    TicketDesk,
    TicketRequest,
)
from sse_bridge.engine import ReconnectEngine
from tests.streams import feed_all, telemetry_frame


def _monitor_from(frames: list[bytes]) -> IntervalMonitor:
    mon = IntervalMonitor()
    out = feed_all(ReconnectEngine(), [b"".join(frames)])
    for f in out:
        mon.ingest_frame(f)
    return mon


def test_differential_trip_flips_interval_to_fault_lock():
    ts = 1_690_000_000_123
    frames = [
        telemetry_frame(10, ts, bay="BAY-3", kind="overcurrent"),
        telemetry_frame(11, ts, bay="BAY-3", kind="differential"),
    ]
    mon = _monitor_from(frames)
    v = mon.view("BAY-3")
    assert v.state == IntervalState.FAULT_LOCK
    assert v.differential_count == 1
    assert v.overcurrent_count == 1
    assert v.events_seen == 2
    assert mon.is_blocked("BAY-3")


def test_same_ms_overcurrent_and_differential_both_counted():
    # Regression: the old timestamp+device dedupe swallowed the differential.
    mon = IntervalMonitor()
    ts = 1_690_000_000_123
    for kind in ("overcurrent", "differential"):
        frame = _frame_obj(10 if kind == "overcurrent" else 11, ts, kind)
        mon.ingest(frame)
    v = mon.view("BAY-3")
    assert v.overcurrent_count == 1
    assert v.differential_count == 1
    assert v.state == IntervalState.FAULT_LOCK


def _frame_obj(seq, ts, kind):
    from sse_bridge.records import Frame
    return __import__("sse_bridge.domain", fromlist=["TelemetryEvent"]).TelemetryEvent(
        seq=seq, ts_ms=ts, bay="BAY-3", kind=kind, raw_kind=kind)


def test_calm_interval_is_ticketable_state():
    mon = _monitor_from([telemetry_frame(1, 1, bay="BAY-5", kind="clear")])
    assert mon.view("BAY-5").state == IntervalState.NORMAL
    assert not mon.is_blocked("BAY-5")


def test_ticket_rejected_on_telemetry_fault_lock():
    mon = _monitor_from([telemetry_frame(11, 100, bay="BAY-3", kind="differential")])
    desk = TicketDesk(mon, quotas={"调度员甲": 5})
    r = desk.request(TicketRequest(bay="BAY-3", dispatcher="调度员甲"))
    assert not r.issued
    assert r.reason == RejectReason.INTERVAL_FAULT_LOCK
    assert len(desk.archive) == 0


def test_ticket_rejected_on_five_prevention_lock_even_when_calm():
    mon = _monitor_from([telemetry_frame(1, 1, bay="BAY-9", kind="clear")])
    desk = TicketDesk(mon, five_prevention={"BAY-9": True}, quotas={"调度员甲": 5})
    r = desk.request(TicketRequest(bay="BAY-9", dispatcher="调度员甲"))
    assert not r.issued
    assert r.reason == RejectReason.FIVE_PREVENTION_LOCK


def test_ticket_rejected_when_dispatcher_quota_exhausted_even_when_calm():
    mon = _monitor_from([telemetry_frame(1, 1, bay="BAY-9", kind="clear")])
    desk = TicketDesk(mon, quotas={"调度员甲": 0})
    r = desk.request(TicketRequest(bay="BAY-9", dispatcher="调度员甲"))
    assert not r.issued
    assert r.reason == RejectReason.QUOTA_EXHAUSTED


def test_other_dispatcher_with_quota_still_gets_ticket():
    mon = _monitor_from([telemetry_frame(1, 1, bay="BAY-9", kind="clear")])
    desk = TicketDesk(mon, quotas={"调度员甲": 0, "调度员乙": 3})
    denied = desk.request(TicketRequest(bay="BAY-9", dispatcher="调度员甲"))
    assert denied.reason == RejectReason.QUOTA_EXHAUSTED
    ok = desk.request(TicketRequest(bay="BAY-9", dispatcher="调度员乙"))
    assert ok.issued
    assert ok.ticket.dispatcher == "调度员乙"
    assert desk.quota("调度员乙") == 2


def test_locked_bay_blocks_everyone_but_other_bay_tickets_ok():
    ts = 100
    mon = _monitor_from([
        telemetry_frame(11, ts, bay="BAY-3", kind="differential"),
        telemetry_frame(1, 1, bay="BAY-9", kind="clear"),
    ])
    desk = TicketDesk(mon, quotas={"甲": 5, "乙": 5})
    assert desk.request(TicketRequest("BAY-3", "甲")).reason == RejectReason.INTERVAL_FAULT_LOCK
    ok = desk.request(TicketRequest("BAY-9", "乙"))
    assert ok.issued


def test_stale_view_is_reread_and_cannot_issue_on_old_calm():
    mon = IntervalMonitor()
    desk = TicketDesk(mon, quotas={"甲": 5})
    stale = mon.view("BAY-3")  # version 0, NORMAL
    # Now a differential trip arrives; live state becomes FAULT_LOCK.
    for f in feed_all(ReconnectEngine(), [telemetry_frame(
            11, 100, bay="BAY-3", kind="differential")]):
        mon.ingest_frame(f)
    r = desk.request(TicketRequest("BAY-3", "甲"), view=stale)
    assert not r.issued
    assert r.stale_read is True
    assert r.reason == RejectReason.INTERVAL_FAULT_LOCK


def test_archived_tickets_are_frozen_and_read_only():
    mon = _monitor_from([telemetry_frame(1, 1, bay="BAY-9", kind="clear")])
    desk = TicketDesk(mon, quotas={"甲": 3})
    issued = []
    for _ in range(2):
        r = desk.request(TicketRequest("BAY-9", "甲"))
        assert r.issued
        issued.append(r.ticket)
    # Issued tickets are frozen dataclasses; later state changes don't mutate.
    with pytest.raises(Exception):
        issued[0].bay = "BAY-X"  # frozen -> FrozenInstanceError
    # Further interval activity on the bay does not rewrite the archive.
    for f in feed_all(ReconnectEngine(), [telemetry_frame(
            11, 200, bay="BAY-9", kind="differential")]):
        mon.ingest_frame(f)
    assert desk.archive[0] == issued[0]
    assert desk.archive[0].interval_state_at_issue == IntervalState.NORMAL
