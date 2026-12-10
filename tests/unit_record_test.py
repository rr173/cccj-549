"""Unit tests for record serialization (encode/decode identity)."""

import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lsmdb.record import (  # noqa: E402
    OP_DELETE,
    OP_PUT,
    OP_PUT_EXPIRE,
    decode,
    decode_full,
    encode,
    encoded_size,
)


def test_roundtrip_basic():
    buf = encode(OP_PUT, 42, b"key", b"value")
    op, seqno, key, value, pos = decode(buf, 0)
    assert op == OP_PUT
    assert seqno == 42
    assert key == b"key"
    assert value == b"value"
    assert pos == len(buf)


def test_expiring_put_roundtrip():
    buf = encode(OP_PUT, 7, b"key", b"value", expire_at=123456789)
    # six-element form on the expiring path, wire op normalized to OP_PUT
    op, seqno, key, value, pos, expire_at = decode(buf, 0)
    assert (op, seqno, key, value, expire_at) == (
        OP_PUT, 7, b"key", b"value", 123456789
    )
    assert pos == len(buf)
    # decode_full always gives the six-element form
    assert decode_full(buf, 0) == (
        OP_PUT, 7, b"key", b"value", len(buf), 123456789
    )
    assert decode_full(encode(OP_PUT, 1, b"k", b"v"), 0)[5] is None
    # the wire marker is present in the raw header but hidden from callers
    assert buf[0] == OP_PUT_EXPIRE


def test_delete_never_carries_expiration():
    buf = encode(OP_DELETE, 7, b"k", b"should-be-dropped", expire_at=99)
    decoded = decode(buf, 0)
    assert len(decoded) == 5  # ordinary v1 shape, no expire field
    op, seqno, key, value, _ = decoded
    assert op == OP_DELETE and value == b""


def test_expiring_concatenated_records_are_self_describing():
    # mixed v1/v2 records inside one WAL-style frame must parse unambiguously
    payload = b"".join([
        encode(OP_PUT, 1, b"a", b"1"),
        encode(OP_PUT, 2, b"b", b"2", expire_at=50),
        encode(OP_DELETE, 3, b"c"),
        encode(OP_PUT, 4, b"d", b"4", expire_at=0),
    ])
    pos = 0
    got = []
    while pos < len(payload):
        rec = decode(payload, pos)
        got.append(rec)
        pos = rec[4]
    assert got == [
        (OP_PUT, 1, b"a", b"1", 19),
        (OP_PUT, 2, b"b", b"2", 46, 50),
        (OP_DELETE, 3, b"c", b"", 64),
        (OP_PUT, 4, b"d", b"4", 91, 0),
    ]


def test_expire_at_validation():
    import pytest
    for bad in (-1, 1.5, "10", True, None):
        if bad is None:
            continue  # None means "no expiration" and is legal
        with pytest.raises((TypeError, ValueError)):
            encode(OP_PUT, 1, b"k", b"v", expire_at=bad)
    with pytest.raises(ValueError):
        encode(OP_PUT, 1, b"k", b"v", expire_at=2 ** 64)


def test_empty_key_and_value():
    buf = encode(OP_PUT, 0, b"", b"")
    op, seqno, key, value, _ = decode(buf, 0)
    assert key == b"" and value == b"" and seqno == 0


def test_binary_with_nul_and_newline():
    k = b"a\x00b\nc\r\xff"
    v = b"\x00\x01\x02\nhello\x00world"
    buf = encode(OP_PUT, 99, k, v)
    op, seqno, key, value, _ = decode(buf, 0)
    assert key == k and value == v


def test_large_value():
    v = os.urandom(1 << 20)  # 1 MiB
    buf = encode(OP_PUT, 1, b"big", v)
    op, seqno, key, value, _ = decode(buf, 0)
    assert value == v


def test_fuzz_roundtrip():
    rng = random.Random(1234)
    for _ in range(2000):
        op = rng.choice([OP_PUT, OP_DELETE])
        seqno = rng.randint(0, 2**63)
        klen = rng.randint(0, 50)
        vlen = 0 if op == OP_DELETE else rng.randint(0, 200)
        k = bytes(rng.getrandbits(8) for _ in range(klen))
        v = bytes(rng.getrandbits(8) for _ in range(vlen))
        buf = encode(op, seqno, k, v)
        assert encoded_size(k, v if op == OP_PUT else b"") == len(buf)
        dop, dseq, dk, dv, dpos = decode(buf, 0)
        assert dop == op and dseq == seqno and dk == k
        assert dv == (v if op == OP_PUT else b"")
        assert dpos == len(buf)


def test_concatenated_records():
    bufs = b"".join(encode(OP_PUT, i, b"k%d" % i, b"v%d" % i) for i in range(10))
    pos = 0
    for i in range(10):
        op, seqno, k, v, pos = decode(bufs, pos)
        assert seqno == i and k == b"k%d" % i and v == b"v%d" % i
    assert pos == len(bufs)


def test_short_buffer_raises():
    buf = encode(OP_PUT, 1, b"key", b"value")
    try:
        decode(buf[:5], 0)
        assert False, "expected ValueError"
    except ValueError:
        pass


def test_bad_op_raises():
    # craft a header with op=9
    import struct
    bad = struct.pack("<BQII", 9, 1, 1, 0) + b"k"
    try:
        decode(bad, 0)
        assert False
    except ValueError:
        pass


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print("PASS", name)
    print("ALL record tests passed")
