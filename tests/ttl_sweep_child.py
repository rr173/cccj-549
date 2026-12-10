"""Child process for expiration-sweep crash tests.

Modes:
  write  : create a fresh database of expiring leases (sync=True), durable.
  sweep  : run a long, explicitly chunked expiration sweep; designed to be
           SIGKILLed at a random point by the parent.
  verify : reopen and assert the formal data and the durable subscription
           queue are mutually consistent, then finish any remaining sweep.

The sweep writes each formal DELETE through the normal WAL path, so every
acknowledged (fsync'ed) delete is simultaneously present in the LSM data and
in the subscription event stream.  A kill can therefore only leave a *prefix*
of the sweep applied — never data/queue disagreement.
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import lsmdb  # noqa: E402

N_KEYS = 400
EXPIRE_AT = 1000
SWEEP_NOW = 5000
SUBSCRIPTION = "feed"


def _open(db_path):
    return lsmdb.open(
        db_path,
        options=lsmdb.Options(
            memtable_max_bytes=2 * 1024,
            block_size=256,
            l0_compaction_trigger=3,
            target_file_size=4 * 1024,
            sync=True,
        ),
    )


def write(db_path):
    db = _open(db_path)
    try:
        db.subscribe(SUBSCRIPTION, None, None)
        for i in range(N_KEYS):
            db.put_expiring(b"dev%05d" % i, b"lease", EXPIRE_AT)
    finally:
        db.close()


def sweep(db_path):
    db = _open(db_path)
    try:
        # Chunk the work through many small interval sweeps so a kill lands
        # at varied points; each chunk is independently durable on return.
        chunk = 8
        for start in range(0, N_KEYS, chunk):
            lo = b"dev%05d" % start
            hi = b"dev%05d" % (start + chunk)
            db.expire_due(SWEEP_NOW, lo=lo, hi=hi)
    finally:
        db.close()


def verify(db_path):
    db = _open(db_path)
    try:
        live = dict(db.scan(None, None))

        # every surviving lease still carries its original expiration and was
        # not touched by a stale delete.
        for key, value in live.items():
            assert value == b"lease", key
            assert db.get_expiry(key) == EXPIRE_AT, key

        # drain the durable subscription queue
        sub = db.subscription(SUBSCRIPTION)
        events = []
        while True:
            batch = sub.fetch(256)
            if not batch:
                break
            events.extend(batch)

        put_keys = [r.key for r in events if r.kind == "put"]
        delete_keys = [r.key for r in events if r.kind == "delete"]

        # exactly one put per key, and deletes only for keys that existed
        assert len(put_keys) == N_KEYS
        assert len(set(put_keys)) == N_KEYS
        assert len(delete_keys) == len(set(delete_keys))

        # THE core invariant: every durable delete event corresponds to a key
        # that is genuinely absent from the formal data (no queue/data split).
        live_keys = set(live)
        for key in delete_keys:
            assert key not in live_keys, (
                "subscription reports delete for live key %r" % key
            )
            assert db.get(key) is None, key

        # deletes and surviving keys partition the original key set
        assert set(delete_keys).isdisjoint(live_keys)
        assert len(delete_keys) + len(live_keys) == N_KEYS

        # finish the interrupted sweep: every remaining lease is now removed
        remaining = db.expire_due(SWEEP_NOW)
        assert sorted(remaining) == sorted(live_keys)
        assert dict(db.scan(None, None)) == {}

        # the completed sweep's delete events are durable as well
        more = []
        while True:
            batch = sub.fetch(256)
            if not batch:
                break
            more.extend(batch)
        assert {r.key for r in more if r.kind == "delete"} == set(live_keys)
    finally:
        db.close()


def main():
    db_path = sys.argv[1]
    mode = sys.argv[2]
    if mode == "write":
        write(db_path)
    elif mode == "sweep":
        sweep(db_path)
    elif mode == "verify":
        verify(db_path)
    else:  # pragma: no cover
        raise SystemExit("unknown mode %r" % mode)


if __name__ == "__main__":
    main()
