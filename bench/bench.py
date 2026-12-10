"""Throughput / latency smoke benchmark for lsmdb.

Not a competitive benchmark — pure Python is modest by design. This exists to
give a feel for relative cost of writes (sync vs async), point reads, and
range scans, and to exercise the engine at volume.

Run:  python bench/bench.py [--n 100000] [--sync] [--value-size 100]
"""

import argparse
import os
import random
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import lsmdb


def human(n):
    for unit in ("", "K", "M", "G"):
        if abs(n) < 1000:
            return "%.1f%s" % (n, unit)
        n /= 1000
    return "%.1fT" % n


def run(n, sync, value_size, keyspace):
    path = tempfile.mkdtemp(prefix="lsm-bench-")
    opt = lsmdb.Options(sync=sync, compaction="hybrid")
    db = lsmdb.open(path, options=opt)
    rng = random.Random(0)
    keys = [b"key:%010d" % i for i in range(keyspace)]
    val = b"v" * value_size

    print("=" * 64)
    print("lsmdb benchmark  n=%s  sync=%s  value_size=%dB  keyspace=%s"
          % (human(n), sync, value_size, human(keyspace)))
    print("  memtable_impl=%s" % db.stats()["memtable_impl"])
    print("-" * 64)

    # writes
    t0 = time.perf_counter()
    for i in range(n):
        db.put(keys[i % keyspace], val)
    dt = time.perf_counter() - t0
    print("PUT   : %s ops in %6.2fs  -> %s ops/s  (%.1f us/op)"
          % (human(n), dt, human(n / dt), dt / n * 1e6))

    db.flush()

    # point reads (random, mostly hits)
    t0 = time.perf_counter()
    hits = 0
    for _ in range(n):
        if db.get(rng.choice(keys)) is not None:
            hits += 1
    dt = time.perf_counter() - t0
    print("GET   : %s ops in %6.2fs  -> %s ops/s  (%.1f us/op)  hits=%s"
          % (human(n), dt, human(n / dt), dt / n * 1e6, human(hits)))

    # point reads (misses — exercises bloom filter rejection)
    misskeys = [b"absent:%010d" % i for i in range(10000)]
    t0 = time.perf_counter()
    for _ in range(n):
        db.get(rng.choice(misskeys))
    dt = time.perf_counter() - t0
    print("GET-  : %s misses in %6.2fs -> %s ops/s (%.1f us/op)  (bloom-gated)"
          % (human(n), dt, human(n / dt), dt / n * 1e6))

    # range scan
    t0 = time.perf_counter()
    total = 0
    for _, _ in db.scan(b"key:", b"key;"):
        total += 1
    dt = time.perf_counter() - t0
    print("SCAN  : %s entries in %6.2fs -> %s entries/s"
          % (human(total), dt, human(total / dt)))

    db.compact()
    st = db.stats()
    print("-" * 64)
    print("levels after compaction:")
    for lv in st["levels"]:
        print("  L%-2d files=%-4d entries=%s" % (lv["level"], lv["files"],
                                                 human(lv["entries"])))
    db.close()
    shutil.rmtree(path, ignore_errors=True)
    print("=" * 64)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=100000)
    ap.add_argument("--sync", action="store_true")
    ap.add_argument("--value-size", type=int, default=100)
    ap.add_argument("--keyspace", type=int, default=50000)
    args = ap.parse_args()
    run(args.n, args.sync, args.value_size, args.keyspace)


if __name__ == "__main__":
    main()
