"""Unit tests for the bloom filter: zero false-negatives, fp near target."""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lsmdb.bloom import BloomFilter  # noqa: E402


def test_no_false_negatives():
    n = 100_000
    bf = BloomFilter.create(n, 0.01)
    keys = [b"key-%07d" % i for i in range(n)]
    for k in keys:
        bf.add(k)
    for k in keys:
        assert k in bf, "false negative: %r" % k


def test_fp_rate_near_target():
    n = 50_000
    target = 0.01
    bf = BloomFilter.create(n, target)
    for i in range(n):
        bf.add(b"present-%07d" % i)
    trials = 50_000
    fp = sum(1 for i in range(trials) if (b"absent-%07d" % i) in bf)
    rate = fp / trials
    # allow generous slack but it must be in the right ballpark
    assert rate < target * 3, "fp rate too high: %.4f (target %.4f)" % (rate, target)


def test_serialization_roundtrip():
    bf = BloomFilter.create(1000, 0.02)
    keys = [b"x%04d" % i for i in range(1000)]
    for k in keys:
        bf.add(k)
    blob = bf.to_bytes()
    bf2 = BloomFilter.from_bytes(blob)
    assert bf2.m == bf.m and bf2.k == bf.k and bf2.n == bf.n
    for k in keys:
        assert k in bf2


def test_empty_filter_rejects():
    bf = BloomFilter.create(10, 0.01)
    assert b"anything" not in bf


def test_bad_magic_raises():
    try:
        BloomFilter.from_bytes(b"XXXX" + b"\x00" * 40)
        assert False
    except ValueError:
        pass


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print("PASS", name)
    print("ALL bloom tests passed")
