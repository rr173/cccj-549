"""Crash-test child process.

Opens a DB with sync=True and applies a DETERMINISTIC op sequence (derived
from a seed, so the parent can reproduce the exact same sequence). After each
op it appends the op INDEX to an fsync'd ack-log, so the parent knows how many
ops were durably acknowledged before the kill.

The parent is then free to SIGKILL this process at any random point (power-loss
simulation, no cleanup).

Durability contract verified by the parent:
  * Every acknowledged op (index < acked_count) is reflected.
  * The recovered DB equals the oracle after applying ops [0, k) for SOME
    k >= acked_count  (in-flight, durable-but-unacked ops are allowed but must
    form a valid prefix of the deterministic sequence).

Usage: crash_child.py <db_path> <ack_log_path> <seed> <n_ops> <keyspace>
"""

import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import lsmdb
from lsmdb.wal import _full_fsync


def gen_ops(seed, n_ops, keyspace):
    """Deterministic op generator shared by child and parent."""
    rng = random.Random(seed)
    keys = [b"k%05d" % i for i in range(keyspace)]
    ops = []
    for i in range(n_ops):
        if rng.random() < 0.7:
            k = rng.choice(keys)
            v = bytes(rng.getrandbits(8) for _ in range(rng.randint(0, 30)))
            ops.append(("PUT", k, v))
        else:
            k = rng.choice(keys)
            ops.append(("DEL", k, None))
    return ops


def main():
    db_path = sys.argv[1]
    ack_path = sys.argv[2]
    seed = int(sys.argv[3])
    n_ops = int(sys.argv[4])
    keyspace = int(sys.argv[5])

    ops = gen_ops(seed, n_ops, keyspace)

    opt = lsmdb.Options(
        memtable_max_bytes=8 * 1024,
        block_size=512,
        l0_compaction_trigger=3,
        target_file_size=8 * 1024,
        sync=True,                 # durability is the whole point here
        compaction="hybrid",
    )
    db = lsmdb.open(db_path, options=opt)
    ack = open(ack_path, "ab", buffering=0)

    for i, (op, k, v) in enumerate(ops):
        if op == "PUT":
            db.put(k, v)
        else:
            db.delete(k)
        # The write is durable now (sync=True). Record the ack durably so the
        # parent's "acked" count is a lower bound on what survived.
        ack.write(b"%d\n" % i)
        _full_fsync(ack.fileno())

    db.close()
    ack.close()


if __name__ == "__main__":
    main()
