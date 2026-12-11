# 变电站遥测事件流断线补推引擎 + 倒闸操作票务台

Reconnect-aware streaming engine for substation telemetry SSE (multi-line
server-sent events) plus the interval-alarm / operation-ticket domain that
sits on top of it.

The bug this replaces: an old receiver de-duplicated on
`(millisecond timestamp, device id)`, so during a lightning strike an
over-current alarm and a **differential trip (差动跳闸)** that arrived in
the *same millisecond* collided and the later, critical trip was swallowed.
It also split multi-line payloads at chunk boundaries and mis-handled CRLF
newlines cut across blocks.

This engine never dedupes on timestamps: it de-dupes on the **authoritative
event sequence number** (`id:` / `eid=`), so two alarms sharing a millisecond
but carrying distinct sequences are both retained.

## Layout

```
sse_bridge/
  parser.py    LineSplitter   -- arbitrary-chunk line/terminator reconstruction
  records.py   FrameParser    -- SSE fields -> Frame (comments/blank/multi-data)
  dedupe.py    Exact / Interval / SlidingWindow sequence indexes
  engine.py    ReconnectEngine + auto_dedupe (byte-budget index selection)
  domain.py    IntervalMonitor + TicketDesk (telemetry / 五防 / quota gates)
tests/
  test_parser.py      arbitrary chunking, CRLF split, CJK split, offsets
  test_engine.py      empty fragments, one-byte, half-frame, heartbeat skip
  test_reconnect.py   replay dedupe, same-ms distinct-seq, offset continuation
  test_dedupe.py      index selection + memory/tolerance trade-off
  test_domain.py      interval alarm state + ticket desk gates
  test_integration.py end-to-end storm -> tickets
  bench_stream.py     36 000-frame / ~4.15 MB fixture builder
  bench.py            timed/RSS acceptance harness (runs in a child process)
```

## Line reconstruction

`LineSplitter` is byte-oriented and accepts `\n`, `\r`, `\r\n`. A CR that ends
a chunk is *deferred* one chunk so it can be distinguished from a CRLF pair
split across the boundary — this is what stops a phantom blank line (and an
early frame dispatch) at block edges. Lines are only UTF-8-decoded once they
are whole, so a multi-byte character split across chunks is safe.

`feed` has a scalar fast-path for one-byte chunks and a compiled-regex
block fast-path (`\r\n|\r|\n`) for long chunks.

## Reconnect model

`ReconnectEngine.feed(chunk) -> list[Frame]` takes any byte slice and returns
only **newly emitted** frames. Two resume strategies:

* `engine.reconnect(resume="replay")` *(default)* — the server re-sends an
  overlap window starting at the last committed event id. The in-flight
  half-frame from the broken link is **discarded** (a truncated frame must
  never be committed) and re-delivered whole by the replay. The dedupe index
  survives, so replayed frames whose sequence is already committed are
  skipped exactly.
* `engine.reconnect(resume="continue")` — byte-offset continuation. In-flight
  line/frame state is **kept**; the continuation bytes complete it; no replay,
  no dedupe needed. The emitted sequence equals the unbroken straight read.

Both modes are proven identical to a straight full read in
`tests/test_reconnect.py` at every cutoff.

## Dedupe index: the memory / tolerance budget

The engine holds a `DedupeIndex` keyed on real sequence numbers.

| index | keeps | memory | replay tolerance |
|---|---|---|---|
| `ExactSeqSet` | every committed seq | ~48 B × stream length | perfect, any gap |
| `IntervalIndex` | merged `[lo,hi]` runs | ~96 B × ranges | great for dense/contiguous overlap; merging can widen small holes |
| `SlidingWindowSet` | last *N* seqs (ring) | bounded by *N* | exact in-window; forgets old (may re-emit far-past replays) |

`auto_dedupe(estimated_frames, byte_budget=42 MiB)` picks the safest index
whose projected footprint fits the budget: exact while it stays under 25 % of
the budget, else a range-capped interval index, else a bounded sliding window.

The deliberate trade-off:

* **Exact** is the safest and simplest, but grows with stream length.
* **Interval** collapses the typical reconnect overlap (a long contiguous
  committed prefix) to a *single* range — 96 B for the whole 36 000-frame
  window here — while preserving real gaps as separate ranges. When range
   count exceeds `max_ranges` it merges the *smallest* hole, spending the
  least out-of-order tolerance.
* **SlidingWindow** guarantees a hard memory ceiling at the cost of forgetting
  far-past commits (an old replay would re-emit rather than be skipped).

## Ticket desk (倒闸操作票务台)

`TicketDesk.request(TicketRequest(bay, dispatcher), view=None)` passes three
gates in order:

1. **Telemetry** — the bay must be `NORMAL`. A differential trip forces
   `FAULT_LOCK` (故障闭锁待查); an over-current alarm sets `OVERCURRENT_ALARM`.
   Both block.
2. **五防闭锁** — no five-prevention interlock prohibition for the bay.
3. **配额** — the requesting dispatcher still holds issuance quota.

A request is issued only when all three pass. A different dispatcher with
quota, on an un-locked bay, is issued normally even while a peer's quota is
exhausted. Passing an `view` that lags the live monitor version triggers a
re-read (读旧版滞后) so a ticket is never issued on a stale "calm" snapshot.
Issued `OperationTicket`s are frozen dataclasses and appended to a read-only
archive (留底/定格); later interval activity never rewrites them.

## Running

```bash
python3 -m pytest tests/           # 86 tests, ~6 s
python3 -m tests.bench             # acceptance harness, prints JSON + summary
```

## Acceptance results (measured)

36 000 unique frames, ~4.15 MB (4 147 338 B of frame payload), reconnect
replay overlap of 600 already-committed frames (904 506 B re-fed). The
harness spawns a fresh child per mode so RSS excludes the fixture builder;
fixtures are read from disk incrementally (single-byte mode still feeds one
byte per `feed()` call but reads 4 KiB blocks, so the timing measures the
engine, not per-byte file I/O).

| bar | byte-by-byte | long block (16 KiB) |
|---|---|---|
| wall time (< 5 s) | **1.47 s** | **0.13 s** |
| peak RSS (< 42 MiB) | **29.4 MiB** | **29.4 MiB** |
| seq == straight read | ✅ | ✅ |
| overlap deduped | 600 / 600 frames (69 570 B) | 600 / 600 |
| emitted frames | 36 000 | 36 000 |
| first-entry preview | @abs 0 B, 46 B | @abs 0 B, 46 B |
| replay bytes reported | 904 506 B fed; 69 570 B overlap skipped | same |
| index (default) | exact, 1 728 000 B, 17 checkpoints | same |
| alt interval index | 1 range, **96 B**, 600 dupes, matches | same |
| alt window index | 21 600 entries, 1 036 800 B, 600 dupes, matches | same |

All three dedupe indexes reproduce the straight read on this stream; the
interval index does it in **96 bytes**, illustrating the compression the
budget mechanism relies on.

> Note: measured on a 1-core aarch64 container with Python 3.11. Numbers vary
> with hardware; the harness exits non-zero if any hard bar is missed.
