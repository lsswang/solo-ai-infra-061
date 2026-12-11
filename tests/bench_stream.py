"""Build a ~36 000-frame / ~4.15 MB reconnect-replay telemetry stream.

Frame shape is calibrated so the natural stream lands near 4.15 MB:

    id: <seq>
    event: telemetry
    data: ts=<ms>;dev=<bay>;kind=<kind>;eid=<seq>
    data: <localized note>第<seq>条
    <blank>

Every fifth pair puts an over-current and a differential trip in the SAME
millisecond with distinct sequences, so the replay exercises the
never-swallow-differential requirement.  Heartbeat comments are interleaved.

``CALM_BAY`` is deliberately kept free of differential trips (only ``clear``
telemetry) so the ticket desk has a genuinely calm interval to issue against,
while other bays carry the fault-lock alarms.

The logical stream is delivered as:

    initial       -- first connection up to the drop point
    continuation  -- the unique frames after the drop point (no overlap)
    replay        -- reconnect replay: overlap window + the continuation

so ``initial + continuation`` is the true whole-stream straight read.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

FRAME_COUNT = 36000
BAYS = ["BAY-3", "BAY-7", "BAY-9", "BAY-12"]
CALM_BAY = "BAY-12"
NOTES = ["保护动作", "重合闸", "遥测越限", "零序告警"]


def frame_bytes(seq: int, ts_ms: int, bay: str, kind: str, note: str) -> bytes:
    # Note the SSE-valid ``data:`` with no optional leading space: it keeps the
    # frame at 113 B so the natural 36 000-frame stream lands at ~4.15 MB.
    return (
        f"id: {seq}\n"
        f"event: telemetry\n"
        f"data:ts={ts_ms};dev={bay};kind={kind};eid={seq}\n"
        f"data:{note}第{seq}条\n"
        "\n"
    ).encode("utf-8")


@dataclass
class ReplayStream:
    initial: bytes           # first connection up to the drop point
    continuation: bytes      # unique frames after the drop (no overlap)
    replay: bytes            # reconnect replay (overlap window + continuation)
    frame_count_first: int   # frames committed before the drop
    total_frames: int        # unique frames across the whole logical stream
    overlap_frames: int      # already-committed frames re-sent on reconnect
    total_bytes: int         # bytes of the unique logical stream (frames only)
    replayed_bytes: int      # bytes fed again during reconnect

    @property
    def logical_full(self) -> bytes:
        """The whole-stream straight read (no reconnect, no overlap)."""
        return self.initial + self.continuation


@dataclass
class _Part:
    data: bytes
    is_frame: bool


def _build_parts(count: int) -> list[_Part]:
    parts: list[_Part] = []
    seq = 1000
    ts = 1_690_000_000_000
    made = 0
    while made < count:
        bay = BAYS[made % len(BAYS)]
        note = NOTES[made % len(NOTES)]
        if made % 5 == 4 and count - made >= 2:
            # Same-millisecond over-current + differential trip, distinct seq.
            # Keep the calm bay out of the differential path.
            trip_bay = bay if bay != CALM_BAY else BAYS[(made + 1) % len(BAYS)]
            parts.append(_Part(frame_bytes(seq, ts, trip_bay, "overcurrent", "过流一段"), True))
            seq += 1
            parts.append(_Part(frame_bytes(seq, ts, trip_bay, "differential", "差动保护跳闸"), True))
            seq += 1
            made += 2
        else:
            if bay == CALM_BAY:
                kind = "clear"
            else:
                kind = "clear" if made % 11 == 0 else "overcurrent"
            parts.append(_Part(frame_bytes(seq, ts, bay, kind, note), True))
            seq += 1
            made += 1
        ts += 1
        if made % 100 == 0:
            parts.append(_Part(
                f": heartbeat {ts} 2026-12-10T00:00:00Z\n\n".encode(), False))
    return parts


def build(count: int = FRAME_COUNT, *, overlap: int = 600,
          drop_fraction: float = 0.8) -> ReplayStream:
    parts = _build_parts(count)

    frame_part_idx = [i for i, p in enumerate(parts) if p.is_frame]
    total_frames = len(frame_part_idx)

    split_frame = int(total_frames * drop_fraction)
    drop_part = frame_part_idx[split_frame]
    replay_from_frame = max(0, split_frame - overlap)
    replay_from_part = frame_part_idx[replay_from_frame]
    head_part = drop_part  # first frame of the continuation (=== first replayed new frame)

    initial = b"".join(p.data for p in parts[:drop_part])
    continuation = b"".join(p.data for p in parts[head_part:])
    replay = (b": reconnect heartbeat\n\n"
              + b"".join(p.data for p in parts[replay_from_part:]))

    total_bytes = sum(len(p.data) for p in parts if p.is_frame)

    return ReplayStream(
        initial=initial,
        continuation=continuation,
        replay=replay,
        frame_count_first=split_frame,
        total_frames=total_frames,
        overlap_frames=split_frame - replay_from_frame,
        total_bytes=total_bytes,
        replayed_bytes=len(replay),
    )


def write_fixture(directory: Path, stream: ReplayStream | None = None) -> dict:
    """Materialise the three feeds + metadata on disk for a worker process."""
    stream = stream or build()
    directory.mkdir(parents=True, exist_ok=True)
    paths = {}
    for name, payload in (
        ("initial", stream.initial),
        ("replay", stream.replay),
        ("logical_full", stream.logical_full),
    ):
        p = directory / f"{name}.bin"
        p.write_bytes(payload)
        paths[name] = str(p)
    return {
        "paths": paths,
        "total_frames": stream.total_frames,
        "frame_count_first": stream.frame_count_first,
        "overlap_frames": stream.overlap_frames,
        "replayed_bytes": stream.replayed_bytes,
        "total_bytes": stream.total_bytes,
        "calm_bay": CALM_BAY,
    }
