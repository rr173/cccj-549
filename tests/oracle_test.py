"""Randomized op battery vs a dict oracle.

Drives random ops against lsmdb AND an in-memory dict; asserts agreement at
every step. Tiny thresholds force constant flushing & compaction so the whole
machine is exercised, not just the memtable. Seeded RNG -> reproducible.
"""

import os
import random
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest  # noqa: E402

import lsmdb  # noqa: E402
from lsmdb.memtable import _HAVE_SORTEDCONTAINERS  # noqa: E402

# The skiplist backend is always available; sorteddict only when installed.
_IMPLS = ["skiplist"] + (["sorteddict"] if _HAVE_SORTEDCONTAINERS else [])


def _small_options(impl, compaction):
    # Tiny thresholds -> hundreds of flushes + compactions during a run.
    return lsmdb.Options(
        memtable_max_bytes=4 * 1024,     # flush every ~40-60 writes
        block_size=512,
        l0_compaction_trigger=3,
        base_level_bytes=16 * 1024,
        target_file_size=8 * 1024,
        bloom_fp_rate=0.01,
        sync=False,                       # speed for the battery (durability has its own test)
        compaction=compaction,
        memtable_impl=impl,
    )


def _weighted_choice(rng):
    r = rng.random()
    if r < 0.45:
        return "put"
    if r < 0.60:
        return "delete"
    if r < 0.85:
        return "get"
    if r < 0.97:
        return "scan"
    return "reopen"


def _run_battery(impl, compaction, n, keyspace, seed):
    rng = random.Random(seed)
    keys = [b"k%05d" % i for i in range(keyspace)]
    path = tempfile.mkdtemp(prefix="lsm-oracle-")
    db = lsmdb.open(path, options=_small_options(impl, compaction))
    oracle = {}
    try:
        for step in range(n):
            op = _weighted_choice(rng)
            if op == "put":
                k = rng.choice(keys)
                v = bytes(rng.getrandbits(8) for _ in range(rng.randint(0, 40)))
                db.put(k, v)
                oracle[k] = v
            elif op == "delete":
                k = rng.choice(keys)
                db.delete(k)
                oracle.pop(k, None)
            elif op == "get":
                k = rng.choice(keys)
                assert db.get(k) == oracle.get(k), (
                    "GET mismatch step=%d key=%r db=%r oracle=%r"
                    % (step, k, db.get(k), oracle.get(k))
                )
            elif op == "scan":
                a, b = rng.choice(keys), rng.choice(keys)
                lo, hi = (a, b) if a <= b else (b, a)
                got = list(db.scan(lo, hi))
                exp = sorted((k, v) for k, v in oracle.items() if lo <= k < hi)
                assert got == exp, (
                    "SCAN mismatch step=%d [%r,%r) db=%r oracle=%r"
                    % (step, lo, hi, got, exp)
                )
            elif op == "reopen":
                db.close()
                db = lsmdb.open(path, options=_small_options(impl, compaction))
                # spot-check a few keys right after recovery
                for _ in range(20):
                    k = rng.choice(keys)
                    assert db.get(k) == oracle.get(k), (
                        "REOPEN mismatch step=%d key=%r" % (step, k)
                    )

        # final full-database verification
        for k in keys:
            assert db.get(k) == oracle.get(k), "FINAL get mismatch key=%r" % k
        full = list(db.scan(None, None))
        exp_full = sorted(oracle.items())
        assert full == exp_full, "FINAL full-scan mismatch"
        # force compaction then re-verify (compaction must preserve semantics)
        db.compact()
        for k in keys:
            assert db.get(k) == oracle.get(k), "POST-COMPACT get mismatch key=%r" % k
        assert list(db.scan(None, None)) == exp_full, "POST-COMPACT scan mismatch"
        return db.stats()
    finally:
        db.close()
        shutil.rmtree(path, ignore_errors=True)


@pytest.mark.parametrize("impl", _IMPLS)
@pytest.mark.parametrize("compaction", ["hybrid", "leveled", "size_tiered"])
def test_oracle_battery(impl, compaction):
    n = int(os.environ.get("LSMDB_BATTERY_N", "20000"))
    _run_battery(impl, compaction, n=n, keyspace=300, seed=42)


def test_oracle_heavy_collisions():
    # tiny keyspace -> heavy overwrite/delete churn on the same keys
    _run_battery(_IMPLS[-1], "hybrid", n=15000, keyspace=20, seed=7)


if __name__ == "__main__":
    # standalone large run (used by `make stress`)
    n = int(os.environ.get("LSMDB_BATTERY_N", "200000"))
    for impl in _IMPLS:
        for comp in ("hybrid", "leveled", "size_tiered"):
            print("battery impl=%s compaction=%s n=%d ..." % (impl, comp, n))
            stats = _run_battery(impl, comp, n=n, keyspace=500, seed=42)
            print("   levels:", [(l["level"], l["files"], l["entries"])
                                 for l in stats["levels"]])
    print("ALL oracle batteries passed")
