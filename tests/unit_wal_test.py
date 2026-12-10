"""Unit tests for the WAL: append/replay identity, torn-tail, CRC stop."""

import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lsmdb.record import OP_DELETE, OP_PUT, encode  # noqa: E402
from lsmdb.wal import WALReader, WALWriter  # noqa: E402


def _tmp_wal():
    d = tempfile.mkdtemp(prefix="lsm-wal-")
    return os.path.join(d, "wal_000000.log")


def test_append_replay_identity():
    path = _tmp_wal()
    w = WALWriter(path, sync=False)
    recs = [
        (OP_PUT, 1, b"a", b"1"),
        (OP_PUT, 2, b"b", b"2"),
        (OP_DELETE, 3, b"a", b""),
        (OP_PUT, 4, b"c", b"\x00\xff\n"),
    ]
    for op, seqno, k, v in recs:
        w.append(encode(op, seqno, k, v))
    w.close()

    got = list(WALReader(path))
    assert got == recs


def test_torn_tail_stops_and_offset():
    path = _tmp_wal()
    w = WALWriter(path, sync=False)
    w.append(encode(OP_PUT, 1, b"a", b"1"))
    w.append(encode(OP_PUT, 2, b"b", b"2"))
    w.close()
    good_size = os.path.getsize(path)

    # append a torn frame: write garbage bytes (a partial header)
    with open(path, "ab") as f:
        f.write(b"\x01\x02\x03")  # 3 bytes < frame header

    reader = WALReader(path)
    got = list(reader)
    assert len(got) == 2
    assert reader.good_offset == good_size

    # truncate and confirm clean
    WALReader.truncate(path, reader.good_offset)
    assert os.path.getsize(path) == good_size
    assert len(list(WALReader(path))) == 2


def test_torn_body_stops():
    path = _tmp_wal()
    w = WALWriter(path, sync=False)
    w.append(encode(OP_PUT, 1, b"a", b"1"))
    w.close()
    good_size = os.path.getsize(path)
    # write a frame header claiming a long body but truncated
    import struct
    with open(path, "ab") as f:
        f.write(struct.pack("<II", 0xDEADBEEF, 1000))  # crc, rlen=1000
        f.write(b"only-a-few-bytes")

    reader = WALReader(path)
    got = list(reader)
    assert len(got) == 1
    assert reader.good_offset == good_size


def test_crc_mismatch_stops():
    path = _tmp_wal()
    w = WALWriter(path, sync=False)
    w.append(encode(OP_PUT, 1, b"a", b"1"))
    w.append(encode(OP_PUT, 2, b"b", b"2"))
    w.close()

    # flip a byte inside the second frame's payload
    data = bytearray(open(path, "rb").read())
    data[-1] ^= 0xFF
    with open(path, "wb") as f:
        f.write(data)

    got = list(WALReader(path))
    assert len(got) == 1  # second frame fails CRC, replay stops at it


def test_empty_wal():
    path = _tmp_wal()
    open(path, "wb").close()
    reader = WALReader(path)
    assert list(reader) == []
    assert reader.good_offset == 0


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print("PASS", name)
    print("ALL wal tests passed")
