"""Reconnect-aware streaming engine for substation telemetry SSE.

Composes:

    raw bytes -> LineSplitter -> FrameParser -> dedupe -> emitted frames

Properties proven by the test-suite:

* Arbitrary chunking: empty fragments, one-byte steps, short-stream
  every-position cuts, newline split across blocks, CJK split across blocks,
  comment heartbeat lines, trailing half-frame.
* On reconnect the server replays an overlap window from the last committed
  sequence.  Replayed frames whose *event sequence* is already committed are
  skipped exactly; frames sharing a millisecond but carrying distinct
  sequences are all retained.
* Emitted sequence after reconnect equals a straight full read.
* The engine never buffers the whole stream; ``feed`` returns frames one
  chunk at a time and the caller consumes them.

Resident memory is bounded two ways: (1) no whole-stream caching, and (2) the
dedupe index is chosen/limited against a byte budget (see ``auto_dedupe``).
"""

from __future__ import annotations

import resource
from dataclasses import dataclass

from .dedupe import (
    DedupeIndex,
    ExactSeqSet,
    IntervalIndex,
    SlidingWindowSet,
)
from .parser import LineSplitter
from .records import Frame, FrameParser


@dataclass(slots=True)
class StreamStats:
    bytes_fed: int = 0
    bytes_on_wire: int = 0        # unique bytes (fed minus replayed overlap)
    replayed_bytes: int = 0       # bytes delivered inside reconnect sessions
    chunks: int = 0
    lines: int = 0
    frames_parsed: int = 0        # frames assembled by the parser
    frames_emitted: int = 0       # new frames passed through dedupe
    duplicate_frames: int = 0     # frames skipped by sequence dedupe
    duplicate_bytes: int = 0      # payload bytes of skipped duplicates
    frames_without_seq: int = 0
    half_frame_discarded: bool = False
    reconnects: int = 0
    checkpoints: int = 0
    first_preview_abs: int | None = None   # absolute offset of first frame
    first_preview: str | None = None
    last_seq: int | None = None


class ReconnectEngine:
    """Feed arbitrary byte chunks; collect new frames via ``feed`` return."""

    def __init__(
        self,
        index: DedupeIndex | None = None,
        *,
        checkpoint_every: int = 2048,
        byte_budget: int | None = None,
    ) -> None:
        self._splitter = LineSplitter()
        self._parser = FrameParser()
        self._index = index if index is not None else ExactSeqSet()
        self._checkpoint_every = max(1, checkpoint_every)
        self._byte_budget = byte_budget
        self._since_checkpoint = 0
        self._checkpoint_log: list[tuple[int, int | None, int, str]] = []
        self.stats = StreamStats()

    # ------------------------------------------------------------------
    @property
    def index(self) -> DedupeIndex:
        return self._index

    @property
    def checkpoint_log(self) -> tuple[tuple[int, int | None, int, str], ...]:
        """Recent (frames_emitted, last_seq, index_footprint, index) snapshots."""
        return tuple(self._checkpoint_log)

    def _emit(self, frame: Frame) -> bool:
        """Apply dedupe. Return True if the frame should be emitted."""
        if frame.seq is None:
            self.stats.frames_without_seq += 1
            return True
        if self._index.is_duplicate(frame.seq):
            self.stats.duplicate_frames += 1
            self.stats.duplicate_bytes += frame.raw_len
            return False
        self._index.add(frame.seq)
        self.stats.last_seq = frame.seq
        return True

    def feed(self, data: bytes) -> list[Frame]:
        """Feed one arbitrary chunk. Returns newly emitted (non-duplicate) frames."""
        if data:
            self.stats.bytes_fed += len(data)
            self.stats.chunks += 1

        lines = self._splitter.feed(data)
        self.stats.lines += len(lines)
        parsed = self._parser.feed(lines)
        self.stats.frames_parsed += len(parsed)

        emitted: list[Frame] = []
        for frame in parsed:
            if not self._emit(frame):
                continue
            self.stats.bytes_on_wire += frame.raw_len
            if self.stats.first_preview_abs is None:
                self.stats.first_preview_abs = frame.start_pos
                self.stats.first_preview = frame.preview
            self.stats.frames_emitted += 1
            emitted.append(frame)
            self._since_checkpoint += 1
            if self._since_checkpoint >= self._checkpoint_every:
                self._checkpoint()

        return emitted

    def _checkpoint(self) -> None:
        self._since_checkpoint = 0
        self.stats.checkpoints += 1
        self._checkpoint_log.append(
            (self.stats.frames_emitted, self.stats.last_seq,
             self._index.footprint(), self._index.describe())
        )
        # Keep the log bounded; it is diagnostic, not authoritative.
        if len(self._checkpoint_log) > 64:
            del self._checkpoint_log[: len(self._checkpoint_log) - 64]

    # ------------------------------------------------------------------
    def reconnect(self, *, resume: str = "replay") -> None:
        """Signal a link drop before the server resumes.

        Two resume strategies are supported:

        * ``resume="replay"`` (default) -- the server re-sends from the last
          committed event id, an overlap window that includes any frame that
          was in flight when the link broke but had not yet been committed.
          The half-assembled line/frame from the broken connection is
          **discarded** here: a truncated frame must never be committed, and
          the replayed window re-delivers it whole.  The dedupe index and the
          last committed sequence are retained, so the replayed overlap is
          skipped by real sequence.

        * ``resume="continue"`` -- byte-offset continuation: the server resumes
          at the exact next byte.  Nothing from the broken connection is lost,
          so the in-flight line/frame state is **kept** and the continuation
          bytes complete it.  This requires no dedupe because there is no
          overlap; the sequence is identical to the unbroken straight read.
        """
        if resume == "continue":
            # Keep splitter + parser state: the partial frame will be completed
            # by the continuation bytes. No half frame is lost.
            self.stats.reconnects += 1
            return
        if resume != "replay":
            raise ValueError(f"unknown resume mode: {resume!r}")

        discarded = self._splitter.pending_bytes()
        if discarded or self._parser.has_partial():
            self.stats.half_frame_discarded = True
        self._splitter = LineSplitter()
        self._parser = FrameParser()
        self.stats.reconnects += 1

    def mark_replayed(self, nbytes: int) -> None:
        """Account bytes delivered inside a reconnect replay window."""
        self.stats.replayed_bytes += nbytes

    def finish(self) -> StreamStats:
        """End of stream: report any trailing half-frame (not emitted)."""
        if self._splitter.pending_bytes() or self._parser.has_partial():
            self.stats.half_frame_discarded = True
        return self.stats


# ----------------------------------------------------------------------
# Index selection: honour a resident byte budget.
# ----------------------------------------------------------------------
def auto_dedupe(
    estimated_frames: int,
    byte_budget: int = 42 * 1024 * 1024,
    *,
    exact_share: float = 0.25,
    window: int = 21600,
) -> DedupeIndex:
    """Pick a dedupe index whose projected footprint fits the budget.

    Exact is preferred (safest) while its projection stays under ``exact_share``
    of the budget.  Otherwise an interval index (compact for dense overlap
    runs) is used; if even interval state could exceed the budget, a bounded
    sliding window is used as the last resort.
    """
    exact_proj = estimated_frames * ExactSeqSet.BYTES_PER_ENTRY
    if exact_proj <= byte_budget * exact_share:
        return ExactSeqSet()

    # Interval: dense overlap windows collapse; budget range count directly.
    max_ranges = max(64, byte_budget // (4 * IntervalIndex.BYTES_PER_RANGE))
    interval_proj = max_ranges * IntervalIndex.BYTES_PER_RANGE
    if interval_proj <= byte_budget * 0.5:
        return IntervalIndex(max_ranges=max_ranges)

    within = max(1, int(byte_budget * 0.5 // SlidingWindowSet.BYTES_PER_ENTRY))
    return SlidingWindowSet(window=min(window, within))


def rss_bytes() -> int:
    """Current process resident set size in bytes (Linux)."""
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
