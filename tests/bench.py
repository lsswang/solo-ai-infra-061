"""Standalone benchmark: 36 000-frame reconnect-replay stream end-to-end.

Two layers:

* ``build`` (in ``bench_stream``) writes the feeds to disk and spawns a
  fresh worker process (``_worker``) per feed mode.  Measuring in a child
  keeps the fixture bytes out of the worker's RSS, so the reported peak
  resident memory reflects only the engine/index/monitor/desk.
* ``_worker`` runs the full pipeline (engine -> interval monitor -> ticket
  desk) over the on-disk feeds, stepping one byte at a time or in 16 KiB
  blocks, and reports time, peak RSS, emitted sequence equality vs. the
  whole-stream straight read, duplicate/replay accounting, index choice +
  footprint, checkpoint cadence, first-frame preview offset/length.

Hard bars (non-zero exit on miss): each feed mode < 5 s; peak RSS < 42 MiB;
emitted sequence == straight read; duplicate count == overlap count.

Usage:
    python3 -m tests.bench
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

TIME_BUDGET_S = 5.0
RSS_BUDGET = 42 * 1024 * 1024
LONG_BLOCK = 16 * 1024


# ----------------------------------------------------------------------
# Worker (runs in a fresh process; must import from repo root)
# ----------------------------------------------------------------------
def _read_feed(path: str, step: int):
    """Yield byte slices of the on-disk feed without loading it whole.

    ``step == 1`` still yields **one byte per piece** (the single-byte
    stepping workload) but reads from disk in larger blocks so we measure the
    engine, not per-byte file I/O syscalls.
    """
    with open(path, "rb") as fh:
        if step == 1:
            block = fh.read(4096)
            while block:
                for i in range(len(block)):
                    yield block[i:i + 1]
                block = fh.read(4096)
        else:
            b = fh.read(step)
            while b:
                yield b
                b = fh.read(step)


def _worker(mode: str, meta_path: str, out_path: str) -> None:
    import resource
    import time

    from sse_bridge import (
        IntervalMonitor,
        ReconnectEngine,
        TicketDesk,
        TicketRequest,
    )
    from sse_bridge.dedupe import ExactSeqSet, IntervalIndex, SlidingWindowSet

    meta = json.loads(Path(meta_path).read_text(encoding="utf-8"))
    paths = meta["paths"]
    step = 1 if mode == "byte" else LONG_BLOCK

    # Keep the fixture path open; read incrementally (no whole-stream load).
    eng = ReconnectEngine(index=ExactSeqSet(), checkpoint_every=2048)
    mon = IntervalMonitor()
    desk = TicketDesk(mon, quotas={"调度员甲": 10_000})

    emitted: list[int] = []
    counters = {"bytes": 0, "replay_bytes": 0}

    def consume(path: str, *, replay: bool = False) -> None:
        for chunk in _read_feed(path, step):
            counters["bytes"] += len(chunk)
            if replay:
                counters["replay_bytes"] += len(chunk)
            for frame in eng.feed(chunk):
                emitted.append(frame.seq)
                mon.ingest_frame(frame)

    t0 = time.perf_counter()
    consume(paths["initial"])
    eng.reconnect()
    consume(paths["replay"], replay=True)
    eng.mark_replayed(counters["replay_bytes"])
    elapsed = time.perf_counter() - t0
    st = eng.finish()
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024

    # Straight read of the same feeds minus overlap: dedupe is off for the
    # comparison, so compare the engine output to an exact index straight
    # read of the full logical stream.
    ref_eng = ReconnectEngine(index=ExactSeqSet())
    ref: list[int] = []
    for chunk in _read_feed(paths["logical_full"], step):
        for frame in ref_eng.feed(chunk):
            ref.append(frame.seq)

    # Diagnostic: compact index footprints on the same fed data.
    indexes = {}
    for name, factory in (
        ("interval", lambda: IntervalIndex(max_ranges=4096)),
        ("window", lambda: SlidingWindowSet(window=21600)),
    ):
        e2 = ReconnectEngine(index=factory(), checkpoint_every=2048)
        for chunk in _read_feed(paths["initial"], step):
            e2.feed(chunk)
        e2.reconnect()
        for chunk in _read_feed(paths["replay"], step):
            e2.feed(chunk)
        s2 = e2.finish()
        indexes[name] = {
            "describe": e2.index.describe(),
            "footprint_bytes": e2.index.footprint(),
            "duplicate_frames": s2.duplicate_frames,
            "matches": e2.stats.frames_emitted == len(ref),
        }

    calm_bay = meta["calm_bay"]
    issued = desk.request(TicketRequest(bay=calm_bay, dispatcher="调度员甲"))

    result = {
        "mode": mode,
        "chunk": step,
        "elapsed_s": round(elapsed, 4),
        "peak_rss_bytes": peak,
        "peak_rss_mb": round(peak / (1024 * 1024), 2),
        "frames_emitted": st.frames_emitted,
        "frames_parsed": st.frames_parsed,
        "duplicate_frames": st.duplicate_frames,
        "duplicate_bytes": st.duplicate_bytes,
        "bytes_fed_total": counters["bytes"],
        "replay_feed_bytes": counters["replay_bytes"],
        "replayed_bytes_reported": st.replayed_bytes,
        "overlap_bytes_skipped": st.duplicate_bytes,
        "first_preview_abs": st.first_preview_abs,
        "first_preview_len": len(st.first_preview or ""),
        "first_preview": st.first_preview,
        "checkpoints": st.checkpoints,
        "index": eng.index.describe(),
        "index_footprint_bytes": eng.index.footprint(),
        "calm_state": mon.view(calm_bay).state.value,
        "ticket_issued": issued.issued,
        "matches_straight_read": emitted == ref,
        "logical_frames": len(ref),
        "indexes": indexes,
        "expected_overlap": meta["overlap_frames"],
        "expected_replayed_bytes": meta["replayed_bytes"],
    }
    Path(out_path).write_text(json.dumps(result, ensure_ascii=False), encoding="utf-8")


# ----------------------------------------------------------------------
def main() -> int:
    from tests.bench_stream import build, write_fixture

    stream = build()
    print(f"stream: total_frames={stream.total_frames} "
          f"overlap_frames={stream.overlap_frames} "
          f"replayed_bytes={stream.replayed_bytes} "
          f"unique_frame_bytes={stream.total_bytes} "
          f"logical_full={len(stream.logical_full)}B")

    ok = True
    results = {}
    with tempfile.TemporaryDirectory(prefix="sse-bench-") as tmp:
        tmpd = Path(tmp)
        meta = write_fixture(tmpd, stream)
        meta_path = tmpd / "meta.json"
        meta_path.write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")

        for mode in ("byte", "block"):
            out_path = tmpd / f"out-{mode}.json"
            proc = subprocess.run(
                [sys.executable, "-m", "tests.bench", "--worker", mode,
                 str(meta_path), str(out_path)],
                check=False,
            )
            if proc.returncode != 0 or not out_path.exists():
                print(f"worker {mode} failed rc={proc.returncode}")
                return 1
            r = json.loads(out_path.read_text(encoding="utf-8"))
            results[mode] = r
            if r["elapsed_s"] > TIME_BUDGET_S:
                ok = False
            if r["peak_rss_bytes"] >= RSS_BUDGET:
                ok = False
            if not r["matches_straight_read"]:
                ok = False
            if r["duplicate_frames"] != stream.overlap_frames:
                ok = False

    print(json.dumps(results, ensure_ascii=False, indent=2))
    peak = max(r["peak_rss_mb"] for r in results.values())
    print(f"max time: byte={results['byte']['elapsed_s']}s "
          f"block={results['block']['elapsed_s']}s")
    print(f"max peak RSS: {peak} MiB (budget 42)")

    # ---- human-readable hard-bar summary ----
    print("\n=== hard bars ===")
    for mode in ("byte", "block"):
        r = results[mode]
        print(f"[{mode}] "
              f"time={r['elapsed_s']}s (<5) "
              f"rss={r['peak_rss_mb']}MiB (<42) "
              f"seq==straight: {r['matches_straight_read']} "
              f"dupes={r['duplicate_frames']}/{r['expected_overlap']} "
              f"emitted={r['frames_emitted']}")
        print(f"       first-entry preview @abs={r['first_preview_abs']}B "
              f"len={r['first_preview_len']}B")
        print(f"       replay fed={r['replay_feed_bytes']}B "
              f"overlap skipped={r['overlap_bytes_skipped']}B "
              f"(dup frames={r['duplicate_frames']})")
        print(f"       dedupe={r['index']} "
              f"footprint={r['index_footprint_bytes']}B "
              f"checkpoints={r['checkpoints']}")
        for name, ix in r["indexes"].items():
            print(f"       alt-index {name}: {ix['describe']} "
                  f"footprint={ix['footprint_bytes']}B "
                  f"dupes={ix['duplicate_frames']} matches={ix['matches']}")

    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "--worker":
        _worker(sys.argv[2], sys.argv[3], sys.argv[4])
        sys.exit(0)
    sys.exit(main())
