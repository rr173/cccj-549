"""Logical record serialization — the single source of truth for the on-disk
unit used everywhere (WAL, memtable encode, SSTable).

Every record is self-describing: the first byte is a wire operation code, so
concatenated records inside one WAL frame can always be told apart without
out-of-band length knowledge.

Wire version 1 (the original format; every record without an expiry):

    op:      1 byte   (0=PUT, 1=DELETE)
    seqno:   8 bytes  uint64
    klen:    4 bytes  uint32
    vlen:    4 bytes  uint32   (0 for DELETE)
    key:     klen bytes
    value:   vlen bytes

Wire version 2 (a formal PUT carrying an absolute expiration instant; the
timestamp semantics are defined by the caller, the engine only stores it):

    op:        1 byte   (2=PUT_WITH_EXPIRE)
    seqno:     8 bytes  uint64
    klen:      4 bytes  uint32
    vlen:      4 bytes  uint32
    expire_at: 8 bytes  uint64
    key:       klen bytes
    value:     vlen bytes

``OP_PUT_EXPIRE`` is a *wire-only* marker: decoders normalize it back to
:data:`OP_PUT` and surface the expiration separately, so in-memory tuples and
the subscription stream keep the ordinary put/delete vocabulary.  A DELETE
never carries an expiry: it removes the previous value (including any
expiration it had) and ordinary deletes keep exactly their historical
behavior.  Existing version-1 databases open unchanged because the version-1
header and byte layout are untouched.

Keeping one encoder/decoder eliminates a whole class of "two encoders
disagree" bugs.
"""

import struct

OP_PUT = 0
OP_DELETE = 1
# Wire-only marker for a PUT record that carries an absolute expiration.
OP_PUT_EXPIRE = 2

# op(1) + seqno(8) + klen(4) + vlen(4)
_HEADER = struct.Struct("<BQII")
HEADER_SIZE = _HEADER.size  # 17

# v2 appends expire_at:8 to the v1 header.
_EXPIRE = struct.Struct("<Q")
EXPIRE_FIELD_SIZE = _EXPIRE.size  # 8
V2_HEADER_SIZE = HEADER_SIZE + EXPIRE_FIELD_SIZE  # 25


def _validate_expire_at(expire_at):
    if isinstance(expire_at, bool) or not isinstance(expire_at, int):
        raise TypeError("expire_at must be an integer or None")
    if expire_at < 0:
        raise ValueError("expire_at must be a non-negative integer")
    if expire_at > 0xFFFFFFFFFFFFFFFF:
        raise ValueError("expire_at does not fit in uint64")
    return expire_at


def encode(op, seqno, key, value=b"", expire_at=None):
    """Encode a logical record to bytes.

    ``value`` is ignored (forced empty) for DELETE so a tombstone never
    carries stale data.  A non-None ``expire_at`` on a PUT selects the
    version-2 wire format and records the absolute expiration instant on the
    value.
    """
    if not isinstance(key, (bytes, bytearray)):
        raise TypeError("key must be bytes")
    if op == OP_DELETE:
        value = b""
        expire_at = None
    elif not isinstance(value, (bytes, bytearray)):
        raise TypeError("value must be bytes")
    key = bytes(key)
    value = bytes(value)
    header = _HEADER.pack(op, seqno, len(key), len(value))
    if expire_at is None:
        return header + key + value
    expire_at = _validate_expire_at(expire_at)
    expire_header = _HEADER.pack(OP_PUT_EXPIRE, seqno, len(key), len(value))
    return expire_header + _EXPIRE.pack(expire_at) + key + value


def decode(buf, pos=0):
    """Decode one record from `buf` starting at `pos`.

    Returns the five-element form ``(op, seqno, key, value, newpos)`` for
    version-1 records and the six-element form
    ``(op, seqno, key, value, newpos, expire_at)`` for an expiring PUT.  The
    returned ``op`` is always :data:`OP_PUT`/:data:`OP_DELETE` — the wire
    marker :data:`OP_PUT_EXPIRE` is normalized away.  Raises ValueError on a
    short or malformed buffer so callers (WAL replay) can detect a torn tail.
    """
    if pos + HEADER_SIZE > len(buf):
        raise ValueError("short record header")
    wire_op, seqno, klen, vlen = _HEADER.unpack_from(buf, pos)
    if wire_op not in (OP_PUT, OP_DELETE, OP_PUT_EXPIRE):
        raise ValueError("bad op byte %r" % (wire_op,))

    if wire_op == OP_PUT_EXPIRE:
        end = pos + V2_HEADER_SIZE + klen + vlen
        if end > len(buf):
            raise ValueError("short expire record body")
        expire_at = _EXPIRE.unpack_from(buf, pos + HEADER_SIZE)[0]
        body_start = pos + V2_HEADER_SIZE
        key = bytes(buf[body_start:body_start + klen])
        value = bytes(buf[body_start + klen:end])
        return OP_PUT, seqno, key, value, end, expire_at

    end = pos + HEADER_SIZE + klen + vlen
    if end > len(buf):
        raise ValueError("short record body")
    key = bytes(buf[pos + HEADER_SIZE:pos + HEADER_SIZE + klen])
    value = bytes(buf[pos + HEADER_SIZE + klen:end])
    if wire_op == OP_DELETE:
        value = b""
    return wire_op, seqno, key, value, end


def decode_full(buf, pos=0):
    """Decode one record and always return the six-element form.

    ``expire_at`` is None for version-1 records.  Callers that need the
    expiration (the memtable/SSTable/WAL pipeline) use this helper so they
    have one uniform tuple shape to thread through the engine.
    """
    decoded = decode(buf, pos)
    if len(decoded) == 6:
        return decoded
    op, seqno, key, value, newpos = decoded
    return op, seqno, key, value, newpos, None


def encoded_size(key, value=b"", expire_at=None):
    """Bytes a record will occupy once encoded."""
    size = HEADER_SIZE + len(key) + len(value)
    if expire_at is not None:
        size += EXPIRE_FIELD_SIZE
    return size
