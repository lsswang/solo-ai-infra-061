"""Dedupe-index selection and the memory/tolerance budget trade-off."""

from __future__ import annotations

from sse_bridge.dedupe import ExactSeqSet, IntervalIndex, SlidingWindowSet
from sse_bridge.engine import auto_dedupe

MIB = 1024 * 1024


def test_auto_dedupe_prefers_exact_at_small_scale():
    idx = auto_dedupe(estimated_frames=36000, byte_budget=42 * MIB)
    assert isinstance(idx, ExactSeqSet)


def test_auto_dedupe_switches_to_compact_index_when_exact_too_heavy():
    # Huge frame count forces exact's projection over the exact share.
    idx = auto_dedupe(estimated_frames=10_000_000, byte_budget=42 * MIB)
    assert isinstance(idx, (IntervalIndex, SlidingWindowSet))
    assert idx.footprint() <= 42 * MIB


def test_auto_dedupe_interval_footprint_within_budget():
    idx = auto_dedupe(estimated_frames=10_000_000, byte_budget=42 * MIB)
    # Whatever was chosen, its projected footprint must respect the budget.
    assert idx.footprint() <= 42 * MIB


def test_interval_collapses_dense_overlap_to_tiny_state():
    # A 36 000-contiguous replay window collapses to a single range: far
    # smaller than exact's per-entry table, at zero lost-tolerance for
    # contiguous commits.
    idx = IntervalIndex(max_ranges=4096)
    for s in range(1000, 1000 + 36000):
        idx.add(s)
    assert len(idx) == 1
    assert idx.footprint() < 200


def test_interval_max_ranges_bounds_fragmentation():
    # Alternating commits create many disjoint ranges; the cap coalesces.
    idx = IntervalIndex(max_ranges=8)
    for k in range(400):
        idx.add(k * 3)  # every third seq -> gaps, many ranges
    assert len(idx) <= 8


def test_window_bounded_memory_scales_with_window_not_stream():
    w = SlidingWindowSet(window=1000)
    for s in range(100000):
        w.add(s)
    assert len(w) == 1000
    assert w.footprint() <= 1000 * SlidingWindowSet.BYTES_PER_ENTRY


def test_window_forgets_far_past_but_interval_exact_preserves():
    # Out-of-order replay from the far past: exact & interval still dedupe;
    # a small window may have evicted the old commits (documented trade-off).
    far = list(range(0, 10000))
    exact = ExactSeqSet()
    interval = IntervalIndex(max_ranges=4096)
    window = SlidingWindowSet(window=64)
    for s in far:
        exact.add(s)
        interval.add(s)
        window.add(s)
    assert exact.is_duplicate(0)
    assert interval.is_duplicate(0)        # one merged range covers it
    assert not window.is_duplicate(0)      # evicted -> would re-emit (tolerant
                                           # of missing replays at the cost of
                                           # possible duplicate bytes)
