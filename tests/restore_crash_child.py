"""Crash child for restore-point rollback confirmation.

Deterministically writes orig data, takes a restore point, damages an interval,
then confirms a rollback and records progress to an fsync'd log. The parent
SIGKILLs it at a random point and verifies the recovered data is either the
pre-confirmation (damaged) state or the fully restored state — never a partial
mix — and that the restore point itself survived.

Usage: restore_crash_child.py <db_path> <ack_path> <seed>
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import lsmdb
from lsmdb.wal import _full_fsync


def u(value):
    return int(value).to_bytes(8, "big")


def gen_state(n=40):
    return [(u(i), b"orig-%03d" % i) for i in range(n)]


def main():
    db_path = sys.argv[1]
    ack_path = sys.argv[2]
    opt = lsmdb.Options(
        memtable_max_bytes=1024,
        block_size=256,
        l0_compaction_trigger=3,
        target_file_size=8 * 1024,
        sync=True,
        compaction="hybrid",
    )
    db = lsmdb.open(db_path, options=opt)
    ack = open(ack_path, "ab", buffering=0)

    def note(tag):
        ack.write(tag + b"\n")
        _full_fsync(ack.fileno())

    state = gen_state()
    for key, value in state:
        db.put(key, value)
    db.flush()
    db.create_restore_point("snap")
    note(b"point")

    for i, (key, _value) in enumerate(state):
        db.put(key, b"bad-%03d" % i)
    db.flush()
    note(b"damaged")

    preview = db.preview_rollback("snap", None, None)
    note(b"preview")
    preview.confirm()
    note(b"confirmed")

    db.close()
    ack.close()


if __name__ == "__main__":
    main()
