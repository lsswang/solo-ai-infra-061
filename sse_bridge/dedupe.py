"""Sequence dedupe indexes for reconnect replay windows.

Design decision that matters here: **dedupe keys on the authoritative event
sequence number**, never on ``(millisecond timestamp, device)``.  Two alarms
sharing a millisecond but carrying distinct ``eid`` values (e.g. an
over-current and a differential trip arriving back-to-back after a lightning
strike) therefore both survive, and replaying a reconnect window drops only
the frames whose exact sequence is already committed.

Three interchangeable indexes trade memory for out-of-order tolerance:

* ``ExactSeqSet``  -- keep every committed sequence.  Zero ambiguity even for
  replay gaps far in the past; grows O(stream length).  Safest, heaviest.
* ``IntervalIndex`` -- coalesce committed sequences into merged
  ``[lo, hi]`` ranges.  Compact for dense/contiguous runs (the common
  reconnect-overlap case), but treats *any* hole inside one merged range as
  "seen", so an out-of-order skip with a real gap could falsely drop.
* ``SlidingWindowSet`` -- remember only the last *N* committed sequences in a
  ring; bounded and exact for in-window keys, forgets everything older.

The engine selects between them via a per-entry byte accounting budget so the
resident memory ceiling is respected even on the 36 000-frame replay stream.
"""

from __future__ import annotations

from typing import Protocol


class DedupeIndex(Protocol):
    name: str

    def add(self, seq: int) -> bool:
        """Record ``seq``; return True if it was *newly* recorded."""

    def is_duplicate(self, seq: int) -> bool:
        ...

    def __len__(self) -> int:
        """Approximate count of live dedupe state (entries/ranges)."""

    def footprint(self) -> int:
        """Approximate resident bytes held by the index."""

    def describe(self) -> str:
        ...


class ExactSeqSet:
    """Keep every committed sequence number. Exact for any replay gap."""

    __slots__ = ("_seen",)

    name = "exact"

    # Python int set: ~slot array pointer + int object, conservatively ~48 B
    # per live element once the set is large.  Used only for budgeting.
    BYTES_PER_ENTRY = 48

    def __init__(self) -> None:
        self._seen: set[int] = set()

    def add(self, seq: int) -> bool:
        if seq in self._seen:
            return False
        self._seen.add(seq)
        return True

    def is_duplicate(self, seq: int) -> bool:
        return seq in self._seen

    def __len__(self) -> int:
        return len(self._seen)

    def footprint(self) -> int:
        return len(self._seen) * self.BYTES_PER_ENTRY

    def describe(self) -> str:
        return f"exact(entries={len(self._seen)})"


class IntervalIndex:
    """Merge committed sequences into disjoint, non-adjacent [lo, hi] runs.

    A dense contiguous run (the typical reconnect overlap: old prefix ..
    resume point) collapses to a single range regardless of its length.  Gaps
    are preserved as separate ranges.  ``max_ranges`` bounds fragmentation:
    when exceeded we merge the nearest pair (widening a hole), which is where
    tolerance is deliberately traded away.
    """

    __slots__ = ("_ranges", "_max_ranges")

    name = "interval"

    # python list node + two ints, amortized, conservative.
    BYTES_PER_RANGE = 96

    def __init__(self, max_ranges: int = 4096) -> None:
        # Sorted list of [lo, hi] inclusive, non-overlapping, non-adjacent.
        self._ranges: list[list[int]] = []
        self._max_ranges = max_ranges

    # -- lookup --------------------------------------------------------
    def is_duplicate(self, seq: int) -> bool:
        lo = 0
        hi = len(self._ranges) - 1
        while lo <= hi:
            mid = (lo + hi) // 2
            a, b = self._ranges[mid]
            if seq < a:
                hi = mid - 1
            elif seq > b:
                lo = mid + 1
            else:
                return True
        return False

    def add(self, seq: int) -> bool:
        if self.is_duplicate(seq):
            return False
        ranges = self._ranges
        lo = 0
        hi = len(ranges) - 1
        idx = 0
        while lo <= hi:
            mid = (lo + hi) // 2
            if ranges[mid][0] < seq:
                lo = mid + 1
            else:
                hi = mid - 1
        idx = lo  # insertion point: before this range

        # Try to merge with left neighbour (idx-1) and right neighbour (idx).
        left_adjacent = idx > 0 and ranges[idx - 1][1] + 1 == seq
        right_adjacent = idx < len(ranges) and ranges[idx][0] - 1 == seq

        if left_adjacent and right_adjacent:
            ranges[idx - 1][1] = ranges[idx][1]
            del ranges[idx]
        elif left_adjacent:
            ranges[idx - 1][1] = seq
        elif right_adjacent:
            ranges[idx][0] = seq
        else:
            ranges.insert(idx, [seq, seq])

        if len(ranges) > self._max_ranges:
            self._coalesce_one()
        return True

    def _coalesce_one(self) -> None:
        """Merge the pair of adjacent ranges with the smallest hole.

        Bounding range count caps resident memory; merging the *smallest* hole
        loses the least out-of-order tolerance.
        """
        ranges = self._ranges
        best_gap = None
        best_i = 0
        for i in range(len(ranges) - 1):
            gap = ranges[i + 1][0] - ranges[i][1] - 1
            if best_gap is None or gap < best_gap:
                best_gap = gap
                best_i = i
        if best_gap is not None:
            ranges[best_i][1] = ranges[best_i + 1][1]
            del ranges[best_i + 1]

    def __len__(self) -> int:
        return len(self._ranges)

    def footprint(self) -> int:
        return len(self._ranges) * self.BYTES_PER_RANGE

    def describe(self) -> str:
        return f"interval(ranges={len(self._ranges)})"


class SlidingWindowSet:
    """Remember only the last ``window`` committed sequences (ring buffer)."""

    __slots__ = ("_window", "_buf", "_seen", "_head", "_size")

    name = "window"

    BYTES_PER_ENTRY = 48

    def __init__(self, window: int = 21600) -> None:
        self._window = window
        self._buf: list[int | None] = [None] * window
        self._seen: set[int] = set()
        self._head = 0
        self._size = 0

    def add(self, seq: int) -> bool:
        if seq in self._seen:
            return False
        evicted = self._buf[self._head]
        if evicted is not None:
            self._seen.discard(evicted)
        else:
            self._size += 1
        self._buf[self._head] = seq
        self._seen.add(seq)
        self._head = (self._head + 1) % self._window
        return True

    def is_duplicate(self, seq: int) -> bool:
        return seq in self._seen

    def __len__(self) -> int:
        return self._size

    def footprint(self) -> int:
        # list slots (8 B) + int objects (~36 B) + set table overhead.
        return self._size * self.BYTES_PER_ENTRY

    def describe(self) -> str:
        return f"window(size={self._size}/{self._window})"
