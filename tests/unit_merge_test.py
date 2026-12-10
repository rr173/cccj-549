"""Unit tests for the k-way merge: dedup keeps highest seqno, tombstone drop."""

import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lsmdb.merge import kway_merge  # noqa: E402
from lsmdb.record import OP_DELETE, OP_PUT  # noqa: E402


def test_simple_merge_sorted():
    a = [(OP_PUT, 1, b"a", b"1"), (OP_PUT, 3, b"c", b"3")]
    b = [(OP_PUT, 2, b"b", b"2"), (OP_PUT, 4, b"d", b"4")]
    out = list(kway_merge([a, b]))
    keys = [k for _, _, k, _ in out]
    assert keys == [b"a", b"b", b"c", b"d"]


def test_dedup_keeps_highest_seqno():
    # same key in three inputs with different seqnos
    a = [(OP_PUT, 1, b"k", b"old")]
    b = [(OP_PUT, 9, b"k", b"newest")]
    c = [(OP_PUT, 5, b"k", b"mid")]
    out = list(kway_merge([a, b, c]))
    assert len(out) == 1
    op, seqno, key, value = out[0]
    assert seqno == 9 and value == b"newest"


def test_tombstone_kept_by_default():
    a = [(OP_PUT, 1, b"k", b"v")]
    b = [(OP_DELETE, 5, b"k", b"")]
    out = list(kway_merge([a, b]))
    assert len(out) == 1
    assert out[0][0] == OP_DELETE and out[0][1] == 5


def test_tombstone_dropped_when_requested():
    a = [(OP_PUT, 1, b"k", b"v")]
    b = [(OP_DELETE, 5, b"k", b"")]
    out = list(kway_merge([a, b], drop_tombstones=True))
    assert out == []


def test_tombstone_drop_only_affects_winning_delete():
    # newest record is a PUT -> kept even with drop_tombstones
    a = [(OP_DELETE, 1, b"k", b"")]
    b = [(OP_PUT, 5, b"k", b"v")]
    out = list(kway_merge([a, b], drop_tombstones=True))
    assert len(out) == 1 and out[0][0] == OP_PUT


def test_empty_inputs():
    assert list(kway_merge([])) == []
    assert list(kway_merge([[], []])) == []


def test_fuzz_against_oracle():
    rng = random.Random(123)
    nsrc = 5
    keyspace = [b"k%03d" % i for i in range(50)]
    sources = []
    oracle = {}  # key -> (seqno, op, value), highest seqno wins
    seqno = 0
    for s in range(nsrc):
        # each source is a sorted set of records with unique keys within it
        chosen = sorted(rng.sample(keyspace, rng.randint(0, 30)))
        recs = []
        for k in chosen:
            seqno += 1
            op = rng.choice([OP_PUT, OP_PUT, OP_DELETE])
            v = b"" if op == OP_DELETE else b"v%d" % seqno
            recs.append((op, seqno, k, v))
            prev = oracle.get(k)
            if prev is None or seqno > prev[0]:
                oracle[k] = (seqno, op, v)
        sources.append(recs)

    out = list(kway_merge(sources))
    # one record per key, sorted, newest seqno
    keys = [k for _, _, k, _ in out]
    assert keys == sorted(keys)
    assert len(keys) == len(set(keys))
    for op, sq, k, v in out:
        exp_seq, exp_op, exp_v = oracle[k]
        assert sq == exp_seq and op == exp_op and v == exp_v

    # with drop_tombstones, surviving puts only
    out2 = list(kway_merge(sources, drop_tombstones=True))
    exp_keys = sorted(k for k, (sq, op, v) in oracle.items() if op == OP_PUT)
    assert [k for _, _, k, _ in out2] == exp_keys


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print("PASS", name)
    print("ALL merge tests passed")
