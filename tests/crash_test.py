"""Crash recovery test — the headline durability proof.

A child process applies a DETERMINISTIC op sequence with sync=True, recording
each acknowledged op index to an fsync'd ack-log. The parent SIGKILLs it at a
random point (power-loss simulation: no cleanup), reopens the DB, and verifies
the rigorous crash-consistency invariant:

    The recovered DB must equal the oracle after applying ops [0, k) for SOME
    k >= acked_count.

That is: every acknowledged op is durable AND the recovered state is a valid
prefix of the operation history (in-flight, durable-but-unacked ops are
allowed but cannot invent or reorder data). This is the standard correctness
criterion for crash recovery.

Also a "torn tail" variant truncating the live WAL to a random byte length.
"""

import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytest  # noqa: E402

import lsmdb  # noqa: E402
from crash_child import gen_ops  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
CHILD = os.path.join(HERE, "crash_child.py")


def _count_acked(ack_path):
    acked = 0
    with open(ack_path, "rb") as f:
        for raw in f:
            raw = raw.strip()
            if not raw:
                continue
            # a torn final line is ignored; only count complete integer lines
            try:
                int(raw)
            except ValueError:
                continue
            acked += 1
    return acked


def _apply_prefix(ops, k):
    oracle = {}
    for op, key, val in ops[:k]:
        if op == "PUT":
            oracle[key] = val
        else:
            oracle.pop(key, None)
    return oracle


def _run_child_and_kill(db_path, ack_path, seed, n_ops, keyspace, kill_after_s):
    proc = subprocess.Popen(
        [sys.executable, CHILD, db_path, ack_path,
         str(seed), str(n_ops), str(keyspace)],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )
    time.sleep(kill_after_s)
    if proc.poll() is None:
        proc.send_signal(signal.SIGKILL)  # power-loss: no cleanup at all
    proc.wait()


@pytest.mark.parametrize("trial", range(8))
def test_sigkill_recovery(trial):
    db_path = tempfile.mkdtemp(prefix="lsm-crash-")
    ack_dir = tempfile.mkdtemp(prefix="lsm-ack-")
    ack_path = os.path.join(ack_dir, "ack.log")
    open(ack_path, "wb").close()
    seed = 7000 + trial
    n_ops = 4000
    keyspace = 200
    try:
        kill_after = 0.15 + 0.18 * (trial % 5)
        _run_child_and_kill(db_path, ack_path, seed, n_ops, keyspace, kill_after)

        acked = _count_acked(ack_path)
        ops = gen_ops(seed, n_ops, keyspace)

        # The child held the directory lock; SIGKILL drops the flock at the OS
        # level, so reopen must succeed.
        db = lsmdb.open(db_path)
        try:
            db_state = dict(db.scan(None, None))
            # also confirm point-get agrees with the scan snapshot
            for k, v in db_state.items():
                assert db.get(k) == v
        finally:
            db.close()

        # The recovered state must equal a VALID PREFIX of the op history with
        # length >= acked. This single invariant simultaneously guarantees:
        #   (a) every acknowledged op is durable (the matched prefix length is
        #       >= acked, so applying ops[0:k] includes all acked ops), and
        #   (b) no data was invented, dropped from the middle, or reordered
        #       (in-flight durable-but-unacked ops are allowed but must extend
        #       the acked prefix, never contradict it).
        matched = None
        for k in range(acked, n_ops + 1):
            if _apply_prefix(ops, k) == db_state:
                matched = k
                break
        assert matched is not None, (
            "trial=%d recovered DB is NOT a valid op-prefix >= acked=%d "
            "(db has %d live keys)" % (trial, acked, len(db_state))
        )
        assert acked > 0, "child acknowledged no ops — increase kill_after"
    finally:
        shutil.rmtree(db_path, ignore_errors=True)
        shutil.rmtree(ack_dir, ignore_errors=True)


def _latest_nonempty_wal(db_path):
    wals = sorted(n for n in os.listdir(db_path)
                  if n.startswith("wal_") and n.endswith(".log"))
    for name in reversed(wals):
        p = os.path.join(db_path, name)
        if os.path.getsize(p) > 0:
            return p
    return None


@pytest.mark.parametrize("trunc_trial", range(6))
def test_torn_tail_recovery(trunc_trial):
    """Write ops cleanly into one memtable/WAL, then truncate the live WAL to a
    random byte length (a torn write). Recovery must open and yield a valid
    prefix of the writes (the last few un-flushed writes may be lost, but the
    DB must be self-consistent and contain no invented data)."""
    rng = random.Random(900 + trunc_trial)
    db_path = tempfile.mkdtemp(prefix="lsm-torn-")
    try:
        opt = lsmdb.Options(memtable_max_bytes=1 << 20, sync=True,
                            block_size=512)
        db = lsmdb.open(db_path, options=opt)
        keys = [b"k%05d" % i for i in range(50)]
        n = 300
        ops = []
        for i in range(n):
            k = rng.choice(keys)
            v = b"v%05d" % i
            db.put(k, v)
            ops.append(("PUT", k, v))
        # Simulate crash WITHOUT close (close would flush): release handles only.
        wal = _latest_nonempty_wal(db_path)
        assert wal is not None
        size = os.path.getsize(wal)
        db._wal.close()
        db._release_lock()
        db._closed = True

        new_len = rng.randint(max(0, size - 80), size - 1)  # torn write
        fd = os.open(wal, os.O_RDWR)
        os.ftruncate(fd, new_len)
        os.close(fd)

        db2 = lsmdb.open(db_path, options=opt)
        try:
            db_state = dict(db2.scan(None, None))
            ks = [k for k in db_state]
            assert ks == sorted(ks), "scan not sorted after torn-tail recovery"
            # recovered state must equal a prefix of the put history (torn tail
            # can only drop a suffix of records, never corrupt earlier ones).
            matched = any(
                _apply_prefix(ops, k) == db_state for k in range(n + 1)
            )
            assert matched, "torn-tail recovery is not a valid op-prefix"
        finally:
            db2.close()
    finally:
        shutil.rmtree(db_path, ignore_errors=True)


if __name__ == "__main__":
    for t in range(8):
        test_sigkill_recovery(t)
        print("PASS sigkill trial", t)
    for t in range(6):
        test_torn_tail_recovery(t)
        print("PASS torn-tail trial", t)
    print("ALL crash tests passed")
