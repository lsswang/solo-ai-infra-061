"""Engine: arbitrary chunking, reconnect overlap dedupe, half-frame handling."""

from __future__ import annotations

import pytest

from sse_bridge.engine import ReconnectEngine
from sse_bridge.dedupe import ExactSeqSet, IntervalIndex, SlidingWindowSet
from tests.streams import (
    all_chunkings,
    feed_all,
    heartbeat,
    mixed_stream,
    telemetry_frame,
)


def _signature(frames):
    return [(f.seq, f.event, f.data, f.fields) for f in frames]


@pytest.mark.parametrize("term", [b"\n", b"\r\n"], ids=["lf", "crlf"])
def test_mixed_stream_identical_under_every_chunking(term):
    data = mixed_stream(term=term)
    ref = feed_all(ReconnectEngine(), [data])
    ref_sig = _signature(ref)
    assert [f.seq for f in ref] == [10, 11, 12, 20]  # both same-ms alarms survive
    for chunks in all_chunkings(data):
        eng = ReconnectEngine()
        got = feed_all(eng, chunks)
        assert _signature(got) == ref_sig
        assert eng.stats.frames_parsed == 4
        assert eng.stats.duplicate_frames == 0


def test_empty_fragments_are_noops():
    data = mixed_stream()
    eng = ReconnectEngine()
    baseline = eng.feed(data)
    eng2 = ReconnectEngine()
    got = []
    for _ in range(50):
        got.extend(eng2.feed(b""))
    got.extend(eng2.feed(data))
    for _ in range(50):
        got.extend(eng2.feed(b""))
    assert _signature(got) == _signature(baseline)


def test_one_byte_stepping_engine():
    data = mixed_stream()
    eng = ReconnectEngine()
    got = []
    for i in range(len(data)):
        got.extend(eng.feed(data[i:i + 1]))
    ref = feed_all(ReconnectEngine(), [data])
    assert _signature(got) == _signature(ref)


def test_cross_block_newline_and_cjk():
    # A frame whose data line contains CJK, and whose CRLF terminator is split.
    data = telemetry_frame(
        99, 5, bay="间隔甲", kind="differential", note="差动跳闸告警", term=b"\r\n"
    )
    ref = feed_all(ReconnectEngine(), [data])
    assert [f.seq for f in ref] == [99]
    for cut in range(len(data) + 1):
        got = feed_all(ReconnectEngine(), [data[:cut], data[cut:]])
        assert _signature(got) == _signature(ref), cut


def test_comment_heartbeats_are_skipped():
    data = b"".join([
        heartbeat("hb1"), b"\n",
        telemetry_frame(1, 100),
        heartbeat("hb2"), b"\n",
    ])
    eng = ReconnectEngine()
    out = feed_all(eng, [data])
    assert [f.seq for f in out] == [1]
    assert eng.stats.frames_parsed == 1


def test_trailing_half_frame_discarded_and_not_emitted():
    full = telemetry_frame(1, 100) + telemetry_frame(2, 200)
    truncated = full[:-3]  # cut the last frame before its blank line completes
    eng = ReconnectEngine()
    out = feed_all(eng, [truncated])
    assert [f.seq for f in out] == [1]  # frame 2 never completed
    st = eng.finish()
    assert st.half_frame_discarded is True


def test_first_preview_offset_points_at_real_frame_start():
    # A leading heartbeat comment must not become the "first frame preview".
    data = b"".join([heartbeat("hb"), b"\n", telemetry_frame(1, 100)])
    eng = ReconnectEngine()
    out = feed_all(eng, [data])
    assert out[0].seq == 1
    st = eng.finish()
    # Absolute offset should skip the heartbeat bytes.
    assert st.first_preview_abs == data.index(b"id: 1")
    assert st.first_preview_abs > 0
    assert st.first_preview.startswith("ts=100")


def test_bytes_on_wire_excludes_duplicates():
    frames = [telemetry_frame(i, 100 + i) for i in range(1, 4)]
    eng = ReconnectEngine()
    feed_all(eng, [b"".join(frames)])
    first_wire = eng.stats.bytes_on_wire
    eng.reconnect()
    feed_all(eng, [b"".join(frames[1:])])   # replay frames 2,3
    st = eng.finish()
    # bytes_on_wire counts only emitted frames; replayed dupes excluded.
    assert st.bytes_fed > st.bytes_on_wire
    assert st.bytes_on_wire == first_wire
    assert st.duplicate_bytes > 0


def test_checkpoint_log_records_cadence():
    frames = [telemetry_frame(i, i) for i in range(1, 21)]
    eng = ReconnectEngine(checkpoint_every=5)
    feed_all(eng, [b"".join(frames)])
    assert eng.stats.checkpoints == 4   # 20 frames / 5
    log = eng.checkpoint_log
    assert len(log) == 4
    assert log[0][0] == 5 and log[-1][0] == 20
    assert log[0][1] == 5 and log[-1][1] == 20   # last_seq snapshots
