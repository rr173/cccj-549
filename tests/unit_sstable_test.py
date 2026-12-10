"""Unit tests for SSTable writer/reader: get, scan, corruption handling."""

import os
import random
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lsmdb.bloom import BloomFilter  # noqa: E402
from lsmdb.errors import CorruptionError  # noqa: E402
from lsmdb.record import OP_DELETE, OP_PUT  # noqa: E402
from lsmdb.sstable import SSTableReader, SSTableWriter  # noqa: E402


def _build(path, records, block_size=4096, fp_rate=0.01):
    """records: sorted list of (op, seqno, key, value)."""
    w = SSTableWriter(path, block_size=block_size)
    bf = BloomFilter.create(max(1, len(records)), fp_rate)
    for op, seqno, key, value in records:
        w.add(op, seqno, key, value)
        bf.add(key)
    w.finalize(bf)


def _tmp():
    d = tempfile.mkdtemp(prefix="lsm-sst-")
    return os.path.join(d, "sst_000000.sst")


def test_write_read_get_all():
    path = _tmp()
    recs = [(OP_PUT, i, b"k%05d" % i, b"v%05d" % i) for i in range(1000)]
    _build(path, recs, block_size=512)  # small blocks -> many blocks
    r = SSTableReader(path)
    assert len(r.index) > 1  # actually produced multiple blocks
    for op, seqno, key, value in recs:
        got = r.get(key)
        assert got == (seqno, op, value), key
    assert r.get(b"missing") is None
    assert r.get(b"k99999") is None  # above max
    assert r.get(b"\x00") is None    # below min
    assert r.min_key == b"k00000"
    assert r.max_key == b"k00999"
    r.close()


def test_scan_ranges():
    path = _tmp()
    recs = [(OP_PUT, i, b"k%05d" % i, b"v") for i in range(100)]
    _build(path, recs, block_size=256)
    r = SSTableReader(path)
    got = [k for _, _, k, _ in r.scan(b"k00010", b"k00020")]
    assert got == [b"k%05d" % i for i in range(10, 20)]
    # full scan
    got_all = [k for _, _, k, _ in r.scan(None, None)]
    assert got_all == [b"k%05d" % i for i in range(100)]
    # open ended low
    assert [k for _, _, k, _ in r.scan(None, b"k00003")] == \
        [b"k00000", b"k00001", b"k00002"]
    r.close()


def test_iter_all_sorted():
    path = _tmp()
    recs = [(OP_PUT, i, b"k%05d" % i, b"v") for i in range(50)]
    _build(path, recs, block_size=128)
    r = SSTableReader(path)
    out = [k for _, _, k, _ in r.iter_all()]
    assert out == sorted(out)
    assert len(out) == 50
    r.close()


def test_tombstones_preserved():
    path = _tmp()
    recs = [
        (OP_PUT, 1, b"a", b"1"),
        (OP_DELETE, 2, b"b", b""),
        (OP_PUT, 3, b"c", b"3"),
    ]
    _build(path, recs)
    r = SSTableReader(path)
    assert r.get(b"b") == (2, OP_DELETE, b"")
    r.close()


def test_requires_sorted_input():
    path = _tmp()
    w = SSTableWriter(path)
    w.add(OP_PUT, 1, b"b", b"1")
    try:
        w.add(OP_PUT, 2, b"a", b"2")  # out of order
        assert False, "expected ValueError"
    except ValueError:
        pass
    w.abort()


def test_corrupt_footer_magic():
    path = _tmp()
    _build(path, [(OP_PUT, 1, b"a", b"1")])
    # corrupt the magic (first 8 bytes of the 40-byte footer)
    data = bytearray(open(path, "rb").read())
    for i in range(8):
        data[-40 + i] = 0
    with open(path, "wb") as f:
        f.write(data)
    try:
        SSTableReader(path)
        assert False, "expected CorruptionError"
    except CorruptionError:
        pass


def test_truncated_file():
    path = _tmp()
    _build(path, [(OP_PUT, i, b"k%03d" % i, b"v") for i in range(50)])
    data = open(path, "rb").read()
    with open(path, "wb") as f:
        f.write(data[:10])  # too small for footer
    try:
        SSTableReader(path)
        assert False
    except CorruptionError:
        pass


def test_corrupt_bloom_magic_raises_corruption():
    """A damaged bloom region must surface as CorruptionError, not a bare
    ValueError leaking out of BloomFilter.from_bytes."""
    from lsmdb.sstable import FOOTER_SIZE, _FOOTER

    path = _tmp()
    _build(path, [(OP_PUT, i, b"k%05d" % i, b"v") for i in range(50)],
           block_size=128)
    raw = bytearray(open(path, "rb").read())
    _, b_off, b_len, i_off, i_len = _FOOTER.unpack_from(raw, len(raw) - FOOTER_SIZE)
    raw[b_off:b_off + 4] = b"\x00\x00\x00\x00"  # clobber the bloom magic
    with open(path, "wb") as f:
        f.write(raw)
    try:
        SSTableReader(path)
        assert False, "expected CorruptionError"
    except CorruptionError:
        pass


def test_corrupt_index_klen_raises_corruption():
    """A bogus key length in the sparse index must be rejected, not silently
    used to build a garbage index that mis-keys later lookups."""
    import struct as _struct

    from lsmdb.sstable import FOOTER_SIZE, _FOOTER

    path = _tmp()
    _build(path, [(OP_PUT, i, b"k%05d" % i, b"v") for i in range(50)],
           block_size=128)
    raw = bytearray(open(path, "rb").read())
    _, b_off, b_len, i_off, i_len = _FOOTER.unpack_from(raw, len(raw) - FOOTER_SIZE)
    _struct.pack_into("<I", raw, i_off, 0xFFFFFFFF)  # first entry klen = huge
    with open(path, "wb") as f:
        f.write(raw)
    try:
        SSTableReader(path)
        assert False, "expected CorruptionError"
    except CorruptionError:
        pass


def test_fuzz_get():
    rng = random.Random(5)
    path = _tmp()
    keys = sorted(set(b"k%06d" % rng.randint(0, 999999) for _ in range(2000)))
    recs = [(OP_PUT, i, k, b"val-%d" % i) for i, k in enumerate(keys)]
    _build(path, recs, block_size=1024)
    r = SSTableReader(path)
    ref = {k: (i, OP_PUT, b"val-%d" % i) for i, k in enumerate(keys)}
    for _ in range(5000):
        k = b"k%06d" % rng.randint(0, 999999)
        assert r.get(k) == ref.get(k)
    r.close()


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print("PASS", name)
    print("ALL sstable tests passed")
