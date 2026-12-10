"""Unit tests for MemTable + the skip-list fallback (both backends)."""

import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest  # noqa: E402

from lsmdb.memtable import _HAVE_SORTEDCONTAINERS, MemTable, SkipList  # noqa: E402
from lsmdb.record import OP_DELETE, OP_PUT  # noqa: E402

# Only test the sorteddict backend when its optional dependency is installed;
# the skiplist backend is always available (pure stdlib).
IMPLS = ["skiplist"] + (["sorteddict"] if _HAVE_SORTEDCONTAINERS else [])


def test_skiplist_basic_ops():
    sl = SkipList(seed=1)
    sl[b"b"] = 2
    sl[b"a"] = 1
    sl[b"c"] = 3
    assert sl[b"a"] == 1
    assert b"a" in sl and b"z" not in sl
    assert list(sl) == [b"a", b"b", b"c"]
    sl[b"a"] = 11  # overwrite
    assert sl[b"a"] == 11
    assert len(sl) == 3


def test_skiplist_irange():
    sl = SkipList(seed=2)
    for i in range(20):
        sl[b"k%02d" % i] = i
    got = list(sl.irange(b"k05", b"k10"))
    assert got == [b"k%02d" % i for i in range(5, 10)]  # [lo, hi)
    # open ended
    assert list(sl.irange(b"k18", None)) == [b"k18", b"k19"]
    assert list(sl.irange(None, b"k02")) == [b"k00", b"k01"]


def test_skiplist_matches_sorted_dict_fuzz():
    rng = random.Random(99)
    sl = SkipList(seed=7)
    ref = {}
    keys = [b"key%03d" % i for i in range(200)]
    for _ in range(5000):
        k = rng.choice(keys)
        v = rng.randint(0, 1000)
        sl[k] = v
        ref[k] = v
    assert list(sl) == sorted(ref)
    for k in keys:
        assert sl.get(k) == ref.get(k)


@pytest.mark.parametrize("impl", IMPLS)
def test_memtable_overwrite_latest_wins(impl):
    mt = MemTable(impl=impl)
    mt.put(b"k", 1, OP_PUT, b"v1")
    mt.put(b"k", 5, OP_PUT, b"v2")
    assert mt.get(b"k") == (5, OP_PUT, b"v2", None)
    mt.put(b"k", 9, OP_DELETE, b"")
    assert mt.get(b"k") == (9, OP_DELETE, b"", None)


@pytest.mark.parametrize("impl", IMPLS)
def test_memtable_expiration_is_stored_and_replaced(impl):
    mt = MemTable(impl=impl)
    mt.put(b"k", 1, OP_PUT, b"v1", expire_at=100)
    assert mt.get(b"k") == (1, OP_PUT, b"v1", 100)
    # renewal replaces value and expiration
    mt.put(b"k", 2, OP_PUT, b"v2", expire_at=200)
    assert mt.get(b"k") == (2, OP_PUT, b"v2", 200)
    # an ordinary put clears the expiration
    mt.put(b"k", 3, OP_PUT, b"v3")
    assert mt.get(b"k") == (3, OP_PUT, b"v3", None)
    # a delete removes the expiration as well
    mt.put(b"k", 4, OP_DELETE, b"")
    assert mt.get(b"k") == (4, OP_DELETE, b"", None)


@pytest.mark.parametrize("impl", IMPLS)
def test_memtable_range_sorted(impl):
    mt = MemTable(impl=impl)
    for i in range(10):
        mt.put(b"k%d" % i, i, OP_PUT, b"v")
    got = [k for k, _ in mt.range(b"k2", b"k6")]
    assert got == [b"k2", b"k3", b"k4", b"k5"]


@pytest.mark.parametrize("impl", IMPLS)
def test_memtable_scan_all_sorted(impl):
    mt = MemTable(impl=impl)
    keys = [b"z", b"a", b"m", b"b"]
    for i, k in enumerate(keys):
        mt.put(k, i, OP_PUT, b"v")
    out = [k for _, _, k, _, _ in mt.scan_all()]
    assert out == sorted(keys)
    # expiration round-trips through scan_all and snapshot()
    mt.put(b"e", 99, OP_PUT, b"vv", expire_at=1234)
    full = {rec[2]: rec[4] for rec in mt.scan_all()}
    assert full[b"e"] == 1234 and full[b"z"] is None
    snap = mt.snapshot()
    assert snap.get(b"e") == (99, OP_PUT, b"vv", 1234)


@pytest.mark.parametrize("impl", IMPLS)
def test_memtable_byte_accounting_grows(impl):
    mt = MemTable(impl=impl)
    assert mt.approx_bytes == 0
    mt.put(b"k", 1, OP_PUT, b"value")
    first = mt.approx_bytes
    assert first > 0
    mt.put(b"k2", 2, OP_PUT, b"value2")
    assert mt.approx_bytes > first


if __name__ == "__main__":
    test_skiplist_basic_ops()
    test_skiplist_irange()
    test_skiplist_matches_sorted_dict_fuzz()
    for impl in IMPLS:
        test_memtable_overwrite_latest_wins(impl)
        test_memtable_range_sorted(impl)
        test_memtable_scan_all_sorted(impl)
        test_memtable_byte_accounting_grows(impl)
    print("ALL memtable tests passed")
