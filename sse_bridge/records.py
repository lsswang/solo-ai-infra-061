"""Turn SSE lines into dispatched frames.

A frame is a group of field lines terminated by a blank line.  Per the SSE
spec:

* ``:...`` lines are comments (used here for heartbeat) and are ignored.
* ``field:value`` lines define fields; one optional leading space after the
  colon is stripped.
* ``data:`` lines accumulate, joined with ``\\n``.
* ``id:`` sets the frame's event id (our authoritative event sequence number).
* An unknown field is ignored.
* Lines with no colon are ignored.

The parser consumes ``(content, raw_len, start_pos)`` tuples and yields
``Frame`` objects at each blank line.  It never looks at raw bytes that the
line splitter has not yet declared a complete line, so multi-byte UTF-8
characters split across chunks are decoded only once they are whole.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(slots=True)
class Frame:
    event: str
    seq: int | None          # authoritative sequence parsed from id= / eid=
    data: str                # joined data payload
    fields: dict[str, str]   # telemetry fields parsed out of data (ts/dev/kind)
    start_pos: int           # absolute byte offset of the frame's first line
    end_pos: int             # absolute byte offset just past the blank line
    raw_len: int             # bytes consumed by the frame incl. terminator
    preview: str             # short preview of the payload for logging


def _parse_data_fields(payload: str) -> dict[str, str]:
    """Parse a ``k=v;k=v`` telemetry payload (first data line)."""
    out: dict[str, str] = {}
    if not payload:
        return out
    first = payload.split("\n", 1)[0]
    for piece in first.split(";"):
        piece = piece.strip()
        if not piece or "=" not in piece:
            continue
        k, v = piece.split("=", 1)
        out[k.strip()] = v.strip()
    return out


def _seq_from(fields: dict[str, str], frame_id: str | None) -> int | None:
    raw = None
    if frame_id is not None:
        raw = frame_id
    elif "eid" in fields:
        raw = fields["eid"]
    elif "seq" in fields:
        raw = fields["seq"]
    if raw is None:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


class FrameParser:
    """Fold complete SSE lines into dispatched frames."""

    __slots__ = (
        "_event", "_id", "_data", "_has_data", "_frame_start", "_seen_any",
    )

    def __init__(self) -> None:
        self._reset()

    def _reset(self) -> None:
        self._event = ""
        self._id: str | None = None
        self._data: list[str] = []
        self._has_data = False
        self._frame_start = -1
        self._seen_any = False

    def feed(
        self, lines: list[tuple[bytes, int, int]]
    ) -> list[Frame]:
        frames: list[Frame] = []
        for content, raw_len, start_pos in lines:
            # Decode only a fully reassembled line -> safe for split UTF-8.
            try:
                line = content.decode("utf-8")
            except UnicodeDecodeError:
                line = content.decode("utf-8", "replace")

            if self._frame_start < 0:
                self._frame_start = start_pos

            if line == "":
                # Blank line: dispatch the pending frame (if it carried data)
                # and reset the per-frame field bag.
                if self._has_data or self._id is not None or self._event:
                    frames.append(self._finish(start_pos, raw_len))
                self._reset()
                continue

            self._seen_any = True
            if line[0] == ":":
                continue  # comment / heartbeat

            colon = line.find(":")
            if colon < 0:
                continue  # field with no value: ignore
            fname = line[:colon]
            value = line[colon + 1:]
            if value.startswith(" "):
                value = value[1:]

            if fname == "data":
                self._data.append(value)
                self._has_data = True
            elif fname == "event":
                self._event = value
            elif fname == "id":
                self._id = value
            # other fields are ignored

        return frames

    def _finish(self, blank_start: int, blank_raw: int) -> Frame:
        payload = "\n".join(self._data) if self._data else ""
        fields = _parse_data_fields(payload)
        seq = _seq_from(fields, self._id)
        preview = payload.split("\n", 1)[0][:96]
        frame = Frame(
            event=self._event or "message",
            seq=seq,
            data=payload,
            fields=fields,
            start_pos=self._frame_start,
            end_pos=blank_start + blank_raw,
            raw_len=(blank_start + blank_raw) - self._frame_start,
            preview=preview,
        )
        return frame

    def has_partial(self) -> bool:
        """True when a frame is mid-assembly (for end-of-stream half-frame)."""
        return self._seen_any or self._has_data or self._id is not None
