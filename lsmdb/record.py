"""Logical record serialization — the single source of truth for the on-disk
unit used everywhere (WAL, memtable encode, SSTable).

Record layout (all integers little-endian):

    op:      1 byte   (0=PUT, 1=DELETE)
    seqno:   8 bytes  uint64
    klen:    4 bytes  uint32
    vlen:    4 bytes  uint32   (0 for DELETE)
    key:     klen bytes
    value:   vlen bytes

Keeping one encoder/decoder eliminates a whole class of "two encoders
disagree" bugs.
"""

import struct

OP_PUT = 0
OP_DELETE = 1

# op(1) + seqno(8) + klen(4) + vlen(4)
_HEADER = struct.Struct("<BQII")
HEADER_SIZE = _HEADER.size  # 17


def encode(op, seqno, key, value=b""):
    """Encode a logical record to bytes.

    `value` is ignored (forced empty) for DELETE so a tombstone never
    carries stale data.
    """
    if not isinstance(key, (bytes, bytearray)):
        raise TypeError("key must be bytes")
    if op == OP_DELETE:
        value = b""
    elif not isinstance(value, (bytes, bytearray)):
        raise TypeError("value must be bytes")
    key = bytes(key)
    value = bytes(value)
    return _HEADER.pack(op, seqno, len(key), len(value)) + key + value


def decode(buf, pos=0):
    """Decode one record from `buf` starting at `pos`.

    Returns (op, seqno, key, value, newpos). Raises ValueError on a short
    or malformed buffer so callers (WAL replay) can detect a torn tail.
    """
    if pos + HEADER_SIZE > len(buf):
        raise ValueError("short record header")
    op, seqno, klen, vlen = _HEADER.unpack_from(buf, pos)
    pos += HEADER_SIZE
    end = pos + klen + vlen
    if end > len(buf):
        raise ValueError("short record body")
    key = bytes(buf[pos:pos + klen])
    value = bytes(buf[pos + klen:end])
    if op not in (OP_PUT, OP_DELETE):
        raise ValueError("bad op byte %r" % (op,))
    return op, seqno, key, value, end


def encoded_size(key, value=b""):
    """Bytes a record will occupy once encoded."""
    return HEADER_SIZE + len(key) + len(value)
