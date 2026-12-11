"""Reconnect replay: sequence-exact dedupe and straight-read equivalence."""

from __future__ import annotations

import pytest

from sse_bridge.dedupe import ExactSeqSet, IntervalIndex, SlidingWindowSet
from sse_bridge.engine import ReconnectEngine
from tests.streams import feed_all, heartbeat, telemetry_frame


def build_frames(n=64, bay="BAY-3", same_ms_pairs=True):
    """N frames; every few frames place two distinct-seq alarms in one ms."""
    frames = []
    seq = 100
    for i in range(n):
        ts = 1_690_000_000_000 + (i // 2) if same_ms_pairs else 1_690_000_000_000 + i * 3
        if same_ms_pairs and i % 5 == 4:
            # pair: overcurrent then differential in the SAME millisecond
            frames.append(telemetry_frame(seq, ts, bay=bay, kind="overcurrent",
                                          note="过流动作"))
            seq += 1
            frames.append(telemetry_frame(seq, ts, bay=bay, kind="differential",
                                          note="差动跳闸"))
            seq += 1
        else:
            frames.append(telemetry_frame(seq, ts, bay=bay, kind="other",
                                          note="遥测"))
            seq += 1
    return frames


def _reconnect_indexes():
    return [
        (ExactSeqSet, {}),
        (IntervalIndex, {"max_ranges": 1024}),
        (SlidingWindowSet, {"window": 256}),
    ]


@pytest.mark.parametrize("index_cls,index_kw", _reconnect_indexes(),
                         ids=["exact", "interval", "window"])
@pytest.mark.parametrize("overlap", [1, 2, 7, 16, 32])
def test_reconnect_replay_matches_straight_read(index_cls, index_kw, overlap):
    frames = build_frames(64)
    # Straight full read (no reconnect) for the ground-truth sequence.
    straight = feed_all(ReconnectEngine(index=index_cls(**index_kw)),
                        [b"".join(frames)])

    # Streamed up to `cut`, link drop, then the server resumes from a sequence
    # `overlap` frames BEFORE the drop -> re-sends an already-committed window.
    n = len(frames)
    cut = n // 2
    eng = ReconnectEngine(index=index_cls(**index_kw))
    out = feed_all(eng, [b"".join(frames[:cut])])
    eng.reconnect()
    # Server replays overlap window (with a fresh heartbeat header).
    replay = heartbeat("reconnect") + b"\n" + b"".join(frames[cut - overlap:])
    eng.mark_replayed(len(replay))
    out += feed_all(eng, [replay])

    assert [f.seq for f in out] == [f.seq for f in straight]
    assert eng.stats.duplicate_frames == overlap
    # Every same-millisecond differential trip survived.
    diff_seqs = [f.seq for f in out if "differential" in f.fields.get("kind", "")]
    assert diff_seqs, "differential trips must not be swallowed"
    # Cross-check all differential frames present in straight read also here.
    straight_diff = [f.seq for f in straight if "differential" in f.fields.get("kind", "")]
    assert diff_seqs == straight_diff


def test_same_millisecond_distinct_sequences_both_retained():
    # Exactly the bug scenario: overcurrent (seq 10) and differential (seq 11)
    # arrive in the same millisecond on the same bay. The differential trip
    # must NOT be deduped away just because the timestamp/device match.
    ts = 1_690_000_000_123
    stream = b"".join([
        telemetry_frame(10, ts, bay="BAY-3", kind="overcurrent", note="过流一段"),
        telemetry_frame(11, ts, bay="BAY-3", kind="differential", note="差动跳闸"),
    ])
    out = feed_all(ReconnectEngine(), [stream])
    assert [f.seq for f in out] == [10, 11]
    kinds = [f.fields["kind"] for f in out]
    assert kinds == ["overcurrent", "differential"]


def test_overlap_replay_with_same_ms_pair_keeps_differential():
    ts = 1_690_000_000_500
    frames = [
        telemetry_frame(1, ts - 10, kind="other"),
        telemetry_frame(2, ts, kind="overcurrent", note="过流"),
        telemetry_frame(3, ts, kind="differential", note="差动"),
        telemetry_frame(4, ts + 1, kind="clear"),
    ]
    eng = ReconnectEngine()
    out = feed_all(eng, [frames[0] + frames[1]])  # committed: 1,2
    eng.reconnect()
    out += feed_all(eng, [b"".join(frames[1:])])   # replay from seq 2
    assert [f.seq for f in out] == [1, 2, 3, 4]
    assert any("differential" in f.fields["kind"] for f in out)


def test_reconnect_with_no_overlap_emits_only_new():
    frames = build_frames(20)
    eng = ReconnectEngine()
    out = feed_all(eng, [b"".join(frames[:10])])
    eng.reconnect()
    out += feed_all(eng, [b"".join(frames[10:])])
    assert [f.seq for f in out] == [f.seq for f in feed_all(
        ReconnectEngine(), [b"".join(frames)])]
    assert eng.stats.duplicate_frames == 0


def test_two_reconnects_chain():
    frames = build_frames(30)
    eng = ReconnectEngine()
    seqs = []
    seqs += [f.seq for f in feed_all(eng, [b"".join(frames[:12])])]
    eng.reconnect()
    seqs += [f.seq for f in feed_all(eng, [b"".join(frames[8:22])])]  # overlap 4
    eng.reconnect()
    seqs += [f.seq for f in feed_all(eng, [b"".join(frames[18:])])]   # overlap 4
    straight = [f.seq for f in feed_all(ReconnectEngine(), [b"".join(frames)])]
    assert seqs == straight


def test_interval_merges_contiguous_sequences():
    idx = IntervalIndex(max_ranges=1024)
    for s in range(100, 200):
        idx.add(s)
    assert len(idx) == 1  # one merged [100,199]
    assert idx.is_duplicate(150)
    assert not idx.is_duplicate(99)
    # A gap creates a second range.
    idx.add(250)
    assert len(idx) == 2


def test_sliding_window_evicts_old_sequences():
    idx = SlidingWindowSet(window=8)
    for s in range(8):
        assert idx.add(s) is True
    assert idx.is_duplicate(0)
    # Adding 9th evicts seq 0.
    assert idx.add(8) is True
    assert not idx.is_duplicate(0)
    assert idx.is_duplicate(8)


def test_exact_set_never_forgets():
    idx = ExactSeqSet()
    for s in range(10000):
        idx.add(s)
    assert idx.is_duplicate(0) and idx.is_duplicate(9999)


@pytest.mark.parametrize("cut_in", ["line", "frame", "between"])
def test_offset_continuation_matches_straight_read(cut_in):
    """resume='continue': server resumes at the exact next byte, no replay."""
    frames = build_frames(24)
    full = b"".join(frames)
    straight = [f.seq for f in feed_all(ReconnectEngine(), [full])]

    # Choose a cut point at a variety of structural positions.
    cuts = {
        "line": len(frames[0]) // 3,                 # inside a line
        "frame": len(frames[0]) + len(frames[1]) // 2,  # inside a frame
        "between": sum(len(x) for x in frames[:5]),  # frame boundary
    }
    cut = cuts[cut_in]
    eng = ReconnectEngine()
    out = eng.feed(full[:cut])
    eng.reconnect(resume="continue")   # keep in-flight state
    out += eng.feed(full[cut:])
    assert [f.seq for f in out] == straight
    assert eng.stats.duplicate_frames == 0
    assert eng.stats.half_frame_discarded is False


@pytest.mark.parametrize("cut", range(0, 12))
def test_offset_continuation_every_short_cut(cut):
    data = b"".join(build_frames(4))
    straight = [f.seq for f in feed_all(ReconnectEngine(), [data])]
    eng = ReconnectEngine()
    out = eng.feed(data[:cut])
    eng.reconnect(resume="continue")
    out += eng.feed(data[cut:])
    assert [f.seq for f in out] == straight


def test_replay_mode_discards_truncated_half_frame():
    frames = build_frames(3)
    full = b"".join(frames)
    cut = len(frames[0]) + len(frames[1]) // 2
    eng = ReconnectEngine()
    out = eng.feed(full[:cut])
    eng.reconnect(resume="replay")
    # Server replays from the start of the frame that was in flight.
    out += eng.feed(full[len(frames[0]):])
    assert [f.seq for f in out] == [f.seq for f in feed_all(ReconnectEngine(), [full])]
    assert eng.stats.half_frame_discarded is True
