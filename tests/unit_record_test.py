"""Unit tests for record serialization (encode/decode identity)."""

import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lsmdb.record import (  # noqa: E402
    OP_DELETE,
    OP_PUT,
    decode,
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


def test_delete_forces_empty_value():
    buf = encode(OP_DELETE, 7, b"k", b"should-be-dropped")
    op, seqno, key, value, _ = decode(buf, 0)
    assert op == OP_DELETE
    assert value == b""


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
