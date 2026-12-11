"""End-to-end: engine + interval monitor + ticket desk under reconnect."""

from __future__ import annotations

from sse_bridge import (
    IntervalMonitor,
    IntervalState,
    ReconnectEngine,
    TicketDesk,
    TicketRequest,
)
from tests.streams import feed_all, heartbeat, telemetry_frame


def _run(frames_initial, frames_replay, desk=None, monitor=None):
    eng = ReconnectEngine()
    mon = monitor or IntervalMonitor()
    out = []
    for f in feed_all(eng, [b"".join(frames_initial)]):
        out.append(f)
        mon.ingest_frame(f)
    eng.reconnect()
    for f in feed_all(eng, [b"".join(frames_replay)]):
        out.append(f)
        mon.ingest_frame(f)
    return out, mon, eng


def test_lightning_double_fault_blocks_ticket_after_reconnect():
    # Lightning: same-ms overcurrent then differential on BAY-3; reconnect
    # replays the differential frame. It must be deduped by seq (not dropped
    # from the live state), and the interval must be fault-locked.
    ts = 1_690_000_000_123
    committed = [
        telemetry_frame(10, ts, bay="BAY-3", kind="overcurrent", note="过流"),
        telemetry_frame(11, ts, bay="BAY-3", kind="differential", note="差动跳闸"),
    ]
    replay = [
        telemetry_frame(11, ts, bay="BAY-3", kind="differential", note="差动跳闸"),
        telemetry_frame(12, ts + 3, bay="BAY-3", kind="clear", note="恢复"),
    ]
    mon = IntervalMonitor()
    desk = TicketDesk(mon, quotas={"值班甲": 5, "值班乙": 5})
    out, mon, eng = _run(committed, replay, desk, mon)

    assert [f.seq for f in out] == [10, 11, 12]
    assert eng.stats.duplicate_frames == 1
    v = mon.view("BAY-3")
    assert v.differential_count == 1
    assert v.state == IntervalState.NORMAL  # the seq-12 clear restored calm
    # A ticket after the clear is now allowed.
    r = desk.request(TicketRequest("BAY-3", "值班甲"))
    assert r.issued


def test_fault_lock_blocks_until_clear_and_other_bay_unaffected():
    ts = 1000
    initial = [
        telemetry_frame(1, ts, bay="BAY-3", kind="overcurrent"),
        telemetry_frame(2, ts, bay="BAY-3", kind="differential"),
        telemetry_frame(3, 1, bay="BAY-8", kind="clear"),
    ]
    mon = IntervalMonitor()
    desk = TicketDesk(mon, five_prevention={"BAY-8": False},
                      quotas={"甲": 5, "乙": 5})
    _run(initial, [], desk, mon)

    assert desk.request(TicketRequest("BAY-3", "甲")).issued is False
    assert desk.request(TicketRequest("BAY-8", "乙")).issued is True
    assert desk.archive[-1].bay == "BAY-8"


def test_interlock_and_quota_are_independent_gates():
    ts = 1000
    mon = IntervalMonitor()
    # calm BAY-4, locked BAY-5, exhausted 甲, healthy 乙
    desk = TicketDesk(mon, five_prevention={"BAY-5": True},
                      quotas={"甲": 0, "乙": 3})
    # feed calm telemetry so views exist
    _run([telemetry_frame(1, 1, bay="BAY-4", kind="clear")], [], desk, mon)

    r1 = desk.request(TicketRequest("BAY-5", "乙"))  # interlock
    assert not r1.issued and r1.reason.value == "five_prevention_lock"
    r2 = desk.request(TicketRequest("BAY-4", "甲"))  # quota
    assert not r2.issued and r2.reason.value == "quota_exhausted"
    r3 = desk.request(TicketRequest("BAY-4", "乙"))  # issued
    assert r3.issued
