"""Shared builders for substation telemetry SSE test streams."""

from __future__ import annotations

from typing import Iterable

NL = b"\n"
CRLF = b"\r\n"


def telemetry_frame(
    seq: int,
    ts_ms: int,
    bay: str = "BAY-3",
    kind: str = "overcurrent",
    note: str = "保护动作",
    *,
    term: bytes = NL,
    with_id: bool = True,
) -> bytes:
    """Build one multi-line telemetry frame terminated by a blank line."""
    lines = []
    if with_id:
        lines.append(f"id: {seq}")
    lines.append("event: telemetry")
    lines.append(f"data: ts={ts_ms};dev={bay};kind={kind};eid={seq}")
    lines.append(f"data: {note}第{seq}条")
    body = term.join(x.encode("utf-8") for x in lines) + term + term
    return body


def heartbeat(text: str = "heartbeat 2026-12-10T00:00:00Z", term: bytes = NL) -> bytes:
    return f": {text}".encode("utf-8") + term


def mixed_stream(*, term: bytes = NL, heartbeats: bool = True) -> bytes:
    """A small, realistic stream: heartbeats, CJK, same-ms same-bay alarms."""
    chunk = []
    if heartbeats:
        chunk.append(heartbeat(term=term))
    # over-current then differential trip in the SAME millisecond, distinct seq.
    together_ts = 1_690_000_000_123
    chunk.append(telemetry_frame(10, together_ts, bay="BAY-3", kind="overcurrent",
                                 note="过流一段动作", term=term))
    chunk.append(telemetry_frame(11, together_ts, bay="BAY-3", kind="differential",
                                 note="差动保护跳闸", term=term))
    if heartbeats:
        chunk.append(heartbeat("hb2", term=term))
    chunk.append(telemetry_frame(12, together_ts + 5, bay="BAY-3", kind="clear",
                                 note="重合成功", term=term))
    chunk.append(telemetry_frame(20, together_ts + 7, bay="BAY-7", kind="overcurrent",
                                 note="过流二段", term=term))
    if heartbeats:
        chunk.append(heartbeat("hb3", term=term))
    return b"".join(chunk)


def replay_overlap(full: bytes, frames: list[bytes], overlap: int,
                   *, heartbeat_prefix: bytes = b"") -> tuple[bytes, bytes]:
    """Split a stream into (initial, reconnect_replay).

    ``initial`` is everything up to the first ``len(frames)-overlap`` frames;
    ``reconnect_replay`` re-sends the last ``overlap`` frames (a fresh
    connection commonly re-emits the heartbeat header first).
    """
    keep = len(frames) - overlap
    initial = b"".join(frames[:keep])
    replay = heartbeat_prefix + b"".join(frames[keep:])
    return initial, replay


def all_chunkings(data: bytes, max_parts: int = 3) -> Iterable[list[bytes]]:
    """Yield a broad set of chunkings covering arbitrary boundaries."""
    n = len(data)
    # Empty fragments mixed in.
    yield [data[i:i + 1] for i in range(n)]
    yield [data]
    yield [b"", data, b""]
    # Every single cut point, two pieces.
    for cut in range(n + 1):
        yield [data[:cut], data[cut:]]
    # Every two-cut-point triple (bounded for large inputs).
    if n <= 96:
        for a in range(n + 1):
            for b in range(a, n + 1):
                yield [data[:a], data[a:b], data[b:]]
    # Uniform chunk sizes covering every remainder.
    for size in range(1, max_parts * 16 + 2):
        if size >= n:
            continue
        yield [data[i:i + size] for i in range(0, n, size)]


def feed_all(engine, chunks: list[bytes]) -> list:
    out = []
    for c in chunks:
        out.extend(engine.feed(c))
    return out
