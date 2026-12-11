"""Line-level SSE decoding that survives arbitrary chunk boundaries.

The splitter is deliberately byte-oriented: callers may feed a stream in
one-byte steps, in 16 KiB blocks, in empty fragments, or split anywhere in
between, and the sequence of reconstructed lines is identical in every case.

Terminators handled: ``\\n`` (LF), ``\\r`` (CR), and ``\\r\\n`` (CRLF).  A CR
that lands at the very end of a chunk is *deferred* until the next chunk so we
can tell ``...\\r\\n`` from ``...\\r`` followed by ordinary content.  This is
what keeps a CRLF pair split across a block boundary from being counted as two
line breaks (which would inject a phantom blank line and dispatch a frame
early).
"""

from __future__ import annotations

import re

# One compiled scanner for block mode: CRLF, lone CR, lone LF, longest first.
_LINE_TERM = re.compile(rb"\r\n|\r|\n")

LF = 0x0A
CR = 0x0D


class LineSplitter:
    """Incrementally split raw bytes into SSE lines.

    ``feed`` returns a list of ``(content, raw_len, start_pos)`` tuples:

    * ``content``    -- the line without its terminator, as bytes.
    * ``raw_len``    -- bytes consumed for this line *including* its terminator.
    * ``start_pos``  -- absolute byte offset of the first content byte.

    Bytes that do not yet form a complete line stay buffered and are carried
    into the next ``feed`` call.
    """

    __slots__ = ("_buf", "_has_buf", "_buf_start", "_pos", "_deferred")

    def __init__(self) -> None:
        self._buf = b""          # partial line content carried across calls
        self._has_buf = False    # whether _buf holds content (vs. empty line)
        self._buf_start = 0      # absolute offset of _buf[0]
        self._pos = 0            # absolute offset of the next incoming byte
        # A completed line whose CR terminator may still be completed to CRLF
        # by the next chunk.  Stored as (content_bytes, content_start_abs).
        self._deferred: tuple[bytes, int] | None = None

    # ------------------------------------------------------------------
    def pending_bytes(self) -> int:
        """Bytes currently held back that would be discarded on a hard cut."""
        held = len(self._buf) if self._has_buf else 0
        if self._deferred is not None:
            # Deferred line content plus the CR terminator it ended on.
            held += len(self._deferred[0]) + 1
        return held

    def feed(self, data: bytes) -> list[tuple[bytes, int, int]]:
        n = len(data)
        if n == 0:
            return []  # empty fragment: no-op, keep all state

        out: list[tuple[bytes, int, int]] = []
        pos = self._pos
        i = 0

        # Resolve a CR that ended the previous chunk.
        if self._deferred is not None:
            content, lstart = self._deferred
            self._deferred = None
            if data[0] == LF:  # CRLF completed here
                out.append((content, (pos + 1) - lstart, lstart))
                i = 1
            else:              # lone CR terminator
                out.append((content, pos - lstart, lstart))

        remaining = n - i
        if remaining == 0:
            self._pos = pos + n
            return out

        buf = self._buf
        has_buf = self._has_buf
        buf_start = self._buf_start

        if remaining == 1:
            # ---- scalar fast path (the one-byte-stepping workload) ----
            b = data[i]
            if has_buf:
                prefix, lstart = buf, buf_start
            else:
                prefix, lstart = None, pos + i
            if b == LF:
                content = prefix if prefix is not None else b""
                out.append((content, (pos + i + 1) - lstart, lstart))
                has_buf = False
                buf = b""
            elif b == CR:
                content = prefix if prefix is not None else b""
                # Always at end of this chunk -> defer CRLF resolution.
                self._deferred = (content, lstart)
                has_buf = False
                buf = b""
            else:
                if has_buf:
                    buf = buf + data[i:i + 1]
                else:
                    buf = data[i:i + 1]
                    buf_start = pos + i
                    has_buf = True
        else:
            # ---- block fast path: regex scans terminators in C ----
            seg = i
            for m in _LINE_TERM.finditer(data, i):
                mstart = m.start()
                mend = m.end()
                if has_buf:
                    content = buf + data[seg:mstart]
                    lstart = buf_start
                else:
                    content = data[seg:mstart]
                    lstart = pos + seg
                if m.group() == b"\r" and mend == n:
                    # Possible CRLF split across the block boundary: defer.
                    self._deferred = (content, lstart)
                    has_buf = False
                    buf = b""
                    seg = mend
                    break
                out.append((content, (pos + mend) - lstart, lstart))
                has_buf = False
                buf = b""
                seg = mend
            # Anything after the last terminator is buffered.
            if seg < n:
                if has_buf:
                    buf = buf + data[seg:n]
                else:
                    buf = data[seg:n]
                    buf_start = pos + seg
                    has_buf = True

        self._buf = buf
        self._has_buf = has_buf
        self._buf_start = buf_start
        self._pos = pos + n
        return out
