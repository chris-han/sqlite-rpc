"""Wire protocol framing and typed value (de)serialization (SR-03, SR-07).

Transport: length-prefixed JSON frames over TCP (loopback by default,
SR-07). JSON is used instead of msgpack/pickle to keep the dependency
footprint at zero (stdlib only) for this standalone package (SR-01) and
to avoid pickle's arbitrary-code-execution surface on a network socket.
Binary BLOB values are base64-encoded inside the JSON envelope since JSON
has no native byte-string type; this is the one place a typed wrapper is
required to preserve SQLite's NULL/INTEGER/REAL/TEXT/BLOB distinction
(bare JSON null/number/string are otherwise unambiguous).

Frame format on the wire:
    4-byte big-endian unsigned length prefix (byte count of the UTF-8
    JSON body), followed by that many bytes of JSON.

Every frame is a JSON object with a "protocol_version" field. A server
or client that receives a frame with a protocol_version it does not
support must raise ProtocolIncompatible rather than guess.
"""
from __future__ import annotations

import base64
import json
import struct
from dataclasses import dataclass, field
from typing import Any

PROTOCOL_VERSION = 1

_MAX_FRAME_BYTES_DEFAULT = 64 * 1024 * 1024  # 64 MiB bound (SR-07)

_LEN_STRUCT = struct.Struct(">I")


class FrameTooLarge(Exception):
    """Raised internally when a frame exceeds the configured bound."""


def _encode_value(value: Any) -> dict:
    """Wrap a single bound-parameter or column value with an explicit
    SQLite type tag so NULL/INTEGER/REAL/TEXT/BLOB survive the JSON hop
    unambiguously (NULL vs the string "null", int vs float, text vs
    BLOB bytes in particular).
    """
    if value is None:
        return {"t": "NULL", "v": None}
    if isinstance(value, bool):
        # bool is a subclass of int in Python; SQLite has no boolean type,
        # it stores bools as 0/1 integers. Tag explicitly to round-trip
        # the Python type on fetch.
        return {"t": "BOOL", "v": int(value)}
    if isinstance(value, int):
        return {"t": "INTEGER", "v": value}
    if isinstance(value, float):
        return {"t": "REAL", "v": value}
    if isinstance(value, (bytes, bytearray)):
        return {"t": "BLOB", "v": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, str):
        return {"t": "TEXT", "v": value}
    raise TypeError(
        f"Unsupported bound parameter type: {type(value).__name__}. "
        "sqlite-rpc supports None, bool, int, float, bytes/bytearray, str."
    )


def _decode_value(encoded: dict) -> Any:
    t = encoded.get("t")
    v = encoded.get("v")
    if t == "NULL":
        return None
    if t == "BOOL":
        return bool(v)
    if t == "INTEGER":
        return int(v)
    if t == "REAL":
        return float(v)
    if t == "TEXT":
        return v
    if t == "BLOB":
        return base64.b64decode(v.encode("ascii"))
    raise ValueError(f"Unknown encoded value type tag: {t!r}")


def encode_params(params: Any) -> Any:
    """Encode a parameter sequence or mapping for the wire.

    Accepts the same shapes sqlite3 accepts: a sequence (positional '?'
    params) or a mapping (named ':name' params). None means no params.
    """
    if params is None:
        return None
    if isinstance(params, dict):
        return {"kind": "mapping", "items": {k: _encode_value(v) for k, v in params.items()}}
    return {"kind": "sequence", "items": [_encode_value(v) for v in params]}


def decode_params(encoded: Any) -> Any:
    if encoded is None:
        return None
    if encoded["kind"] == "mapping":
        return {k: _decode_value(v) for k, v in encoded["items"].items()}
    return [_decode_value(v) for v in encoded["items"]]


def encode_row(row: Any) -> list:
    return [_encode_value(v) for v in row]


def decode_row(encoded_row: list) -> tuple:
    return tuple(_decode_value(v) for v in encoded_row)


@dataclass
class Frame:
    """One protocol message. `kind` distinguishes request/response/error
    frames; `payload` carries the kind-specific body."""

    kind: str
    payload: dict = field(default_factory=dict)
    protocol_version: int = PROTOCOL_VERSION

    def to_bytes(self, max_frame_bytes: int = _MAX_FRAME_BYTES_DEFAULT) -> bytes:
        body = json.dumps(
            {
                "protocol_version": self.protocol_version,
                "kind": self.kind,
                "payload": self.payload,
            },
            separators=(",", ":"),
        ).encode("utf-8")
        if len(body) > max_frame_bytes:
            raise FrameTooLarge(f"frame of {len(body)} bytes exceeds bound {max_frame_bytes}")
        return _LEN_STRUCT.pack(len(body)) + body

    @classmethod
    def from_json_obj(cls, obj: dict) -> "Frame":
        # protocol_version has no default here: a peer that omits it is
        # speaking something this wire format cannot identify, and
        # defaulting it to "whatever version we are" would silently mask
        # a real incompatibility instead of surfacing it (SR-08). Use a
        # value no real sender would send (0) so the version-mismatch
        # check downstream reliably raises ProtocolIncompatible for it.
        return cls(
            kind=obj["kind"],
            payload=obj.get("payload", {}),
            protocol_version=obj.get("protocol_version", 0),
        )


def read_exact(sock, n: int) -> bytes:
    """Read exactly n bytes from a blocking socket or raise ConnectionError."""
    chunks = []
    remaining = n
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("peer closed connection while reading frame")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def recv_frame(sock, max_frame_bytes: int = _MAX_FRAME_BYTES_DEFAULT) -> Frame:
    header = read_exact(sock, _LEN_STRUCT.size)
    (length,) = _LEN_STRUCT.unpack(header)
    if length > max_frame_bytes:
        raise FrameTooLarge(f"incoming frame of {length} bytes exceeds bound {max_frame_bytes}")
    body = read_exact(sock, length)
    try:
        obj = json.loads(body.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(f"malformed frame body: {exc}") from exc
    return Frame.from_json_obj(obj)


def send_frame(sock, frame: Frame, max_frame_bytes: int = _MAX_FRAME_BYTES_DEFAULT) -> None:
    sock.sendall(frame.to_bytes(max_frame_bytes=max_frame_bytes))
