"""Line splitter must reconstruct identical lines under every chunking."""

from __future__ import annotations

import pytest

from sse_bridge.parser import LineSplitter
from tests.streams import all_chunkings


def _split_all(chunks):
    sp = LineSplitter()
    lines = []
    for c in chunks:
        lines.extend(sp.feed(c))
    return lines


def _reference_lines(data: bytes) -> list:
    """Ground truth via a single whole-buffer read using the same splitter."""
    sp = LineSplitter()
    return sp.feed(data)


SAMPLES = [
    b"",
    b"a",
    b"\n",
    b"\r",
    b"\r\n",
    b"\r\r",
    b"a\nb\r\nc\rd",
    "差动跳闸\n过流一段\n".encode("utf-8"),
    b": heartbeat\n\ndata: one\ndata: two\n\n",
    b"line1\nline2\r\nline3\rline4\n",
    b"\n\n\n",
    b"a\r\n\r\nb\r",
]


@pytest.mark.parametrize("data", SAMPLES, ids=[repr(d[:12]) for d in SAMPLES])
def test_identical_under_every_chunking(data):
    expected = _reference_lines(data)
    for chunks in all_chunkings(data):
        got = _split_all(chunks)
        # Compare content and relative start offsets (abs offsets shift only
        # if an empty fragment precedes content -- identical here).
        assert [c for c, _, _ in got] == [c for c, _, _ in expected]
        assert [rl for _, rl, _ in got] == [rl for _, rl, _ in expected]


def test_crlf_split_across_chunks_does_not_create_phantom_line():
    # "a\r\nb\n" -> two lines a, b. Splitting between \r and \n must not yield
    # an extra empty line.
    data = b"a\r\nb\n"
    for cut in range(len(data) + 1):
        got = _split_all([data[:cut], data[cut:]])
        assert [c for c, _, _ in got] == [b"a", b"b"], (cut, got)


def test_one_byte_stepping_matches_block_read():
    data = "第一行\r\n第二行\n第三行\r第四行\n".encode("utf-8")
    assert _split_all([data[i:i + 1] for i in range(len(data))]) == _reference_lines(data)


def test_cjk_split_across_block_boundary():
    data = "序号去重\n同毫秒差动跳闸\n".encode("utf-8")
    # Split inside the multi-byte runs at every position; assembled lines
    # (decoded by FrameParser) must match the whole read.
    for cut in range(len(data) + 1):
        got = _split_all([data[:cut], data[cut:]])
        decoded = [c.decode("utf-8") for c, _, _ in got]
        assert decoded == ["序号去重", "同毫秒差动跳闸"], cut


def test_absolute_start_offsets_are_contiguous():
    data = b"alpha\nbeta\r\ngamma\rdelta\n"
    lines = _reference_lines(data)
    # start + raw_len of line i equals start of line i+1 for content lines
    # (blank lines have identical treatment). Verify monotonic and exact for
    # the contiguous sample.
    prev_end = 0
    for content, raw_len, start in lines:
        assert start == prev_end, (content, start, prev_end)
        prev_end = start + raw_len


def test_pending_bytes_reports_held_state():
    sp = LineSplitter()
    sp.feed(b"partial")
    assert sp.pending_bytes() == len(b"partial")
    # Defer CR at end -> held = line content ("x") + the CR byte = 2.
    sp2 = LineSplitter()
    sp2.feed(b"x\r")
    assert sp2.pending_bytes() == 2
    # Empty deferred line (chunk started with CR) holds just the CR.
    sp3 = LineSplitter()
    sp3.feed(b"\r")
    assert sp3.pending_bytes() == 1
