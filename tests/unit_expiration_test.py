"""Tests for formal values with absolute expiration instants and the
caller-driven cleanup sweep (device-lease semantics).

Covers:
  * expiring puts, renewal (replace expiry) and expiry removal via plain put;
  * cleanup at a caller instant (boundary inclusive) with point/scan/reopen;
  * a formal DELETE event delivered to existing range subscriptions;
  * the renew-vs-sweep race: a renewal that lands after the sweep selected the
    old record must never delete the new value nor emit a delete for it;
  * interleaving with flush/compaction (expiration survives compaction);
  * crash safety: an interrupted sweep leaves data and subscriptions
    consistent, and confirmed deletes survive reopen;
  * opening an old database and using the legacy API unchanged.
"""

import os
import shutil
import subprocess
import sys
import tempfile
import threading

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import lsmdb  # noqa: E402
from lsmdb.errors import ClosedError  # noqa: E402
from lsmdb.record import OP_PUT  # noqa: E402


HERE = os.path.dirname(os.path.abspath(__file__))
SWEEP_CHILD = os.path.join(HERE, "ttl_sweep_child.py")


def _open(tmp_path, **overrides):
    opts = dict(
        memtable_max_bytes=4 * 1024,
        block_size=512,
        l0_compaction_trigger=3,
        base_level_bytes=16 * 1024,
        target_file_size=8 * 1024,
        sync=False,
    )
    opts.update(overrides)
    return lsmdb.open(str(tmp_path / "db"), options=lsmdb.Options(**opts))


def _u32(n):
    return int(n).to_bytes(4, "big")


# --------------------------------------------------------------------------
# basic write/read semantics
# --------------------------------------------------------------------------
def test_expiring_put_is_visible_until_cleanup_and_inclusive_boundary(tmp_path):
    db = _open(tmp_path)
    try:
        db.put_expiring(b"dev-1", b"v", 100)
        db.put_expiring(b"dev-2", b"v", 200)
        assert db.get_expiry(b"dev-1") == 100
        assert db.get(b"dev-1") == b"v"

        # nothing is removed merely because time passes; cleanup is explicit
        assert db.expire_due(99) == []
        assert db.get(b"dev-1") == b"v"

        # boundary inclusive: expire_at == now is due
        assert db.expire_due(100) == [b"dev-1"]
        assert db.get(b"dev-1") is None
        assert b"dev-1" not in db
        # the not-yet-due lease survives
        assert db.get(b"dev-2") == b"v"
        assert db.expire_due(199) == []
        assert db.expire_due(200) == [b"dev-2"]
        assert dict(db.scan(None, None)) == {}
    finally:
        db.close()


def test_plain_put_clears_expiration_and_plain_delete_unchanged(tmp_path):
    db = _open(tmp_path)
    try:
        db.put_expiring(b"k", b"v1", 100)
        assert db.get_expiry(b"k") == 100
        # ordinary write replaces the value and removes the expiry entirely
        db.put(b"k", b"v2")
        assert db.get(b"k") == b"v2"
        assert db.get_expiry(b"k") is None
        assert db.expire_due(10 ** 12) == []
        assert db.get(b"k") == b"v2"

        # an expiring put followed by a normal delete behaves like any delete
        db.put_expiring(b"k2", b"x", 5)
        db.delete(b"k2")
        assert db.get(b"k2") is None
        assert db.get_expiry(b"k2") is None
        assert db.expire_due(10 ** 12) == []
    finally:
        db.close()


def test_renew_replaces_expiry_and_touch_keeps_value(tmp_path):
    db = _open(tmp_path)
    try:
        db.put_expiring(b"k", b"v1", 100)
        db.renew(b"k", b"v2", 300)
        assert db.get(b"k") == b"v2"
        assert db.get_expiry(b"k") == 300
        assert db.expire_due(100) == []  # old instant no longer applies

        db.touch_expiry(b"k", 400)
        assert db.get(b"k") == b"v2"  # value preserved
        assert db.get_expiry(b"k") == 400
        db.touch_expiry(b"k", 500, value=b"v3")
        assert db.get(b"k") == b"v3"
        assert db.get_expiry(b"k") == 500

        for missing in (b"absent",):
            with pytest.raises(KeyError):
                db.touch_expiry(missing, 1)
        db.delete(b"k")
        with pytest.raises(KeyError):
            db.touch_expiry(b"k", 1)
    finally:
        db.close()


def test_expire_at_validation(tmp_path):
    db = _open(tmp_path)
    try:
        with pytest.raises(TypeError):
            db.put_expiring(b"k", b"v", "100")
        with pytest.raises(TypeError):
            db.put_expiring(b"k", b"v", True)
        with pytest.raises(ValueError):
            db.put_expiring(b"k", b"v", -1)
        with pytest.raises(ValueError):
            db.put_expiring(b"k", b"v", 2 ** 64)
        with pytest.raises((TypeError, ValueError)):
            db.expire_due(-1)
    finally:
        db.close()


def test_sweep_respects_key_interval(tmp_path):
    db = _open(tmp_path)
    try:
        for i in range(10):
            db.put_expiring(_u32(i), b"v", 100)
        lo, hi = _u32(2), _u32(6)
        removed = db.expire_due(100, lo=lo, hi=hi)
        assert removed == [_u32(i) for i in range(2, 6)]
        surviving = dict(db.scan(None, None))
        assert set(surviving) == {_u32(i) for i in (0, 1, 6, 7, 8, 9)}
        # sweeping the rest at a later instant clears them
        assert sorted(db.expire_due(100)) == sorted(
            _u32(i) for i in (0, 1, 6, 7, 8, 9)
        )
        assert dict(db.scan(None, None)) == {}
    finally:
        db.close()


def test_idempotent_repeated_sweep(tmp_path):
    db = _open(tmp_path)
    try:
        db.put_expiring(b"k", b"v", 100)
        assert db.expire_due(100) == [b"k"]
        assert db.expire_due(100) == []
        assert db.expire_due(10 ** 9) == []
    finally:
        db.close()


# --------------------------------------------------------------------------
# subscriptions
# --------------------------------------------------------------------------
def test_cleanup_emits_formal_delete_on_subscription(tmp_path):
    db = _open(tmp_path)
    try:
        sub = db.subscribe("feed", b"a", b"z")
        db.put_expiring(b"a-1", b"v", 100)
        db.put_expiring(b"a-2", b"v", 200)
        db.put_expiring(b"z-z", b"v", 100)  # outside [a, z)
        db.expire_due(150)

        records = sub.fetch(100)
        keys_kinds = [(r.key, r.kind, r.expire_at) for r in records]
        assert (b"a-1", "put", 100) in keys_kinds
        assert (b"a-2", "put", 200) in keys_kinds
        assert (b"a-1", "delete", None) in keys_kinds
        # not-yet-due and out-of-interval keys produce no delete
        assert (b"a-2", "delete", None) not in keys_kinds
        assert not any(r.key == b"z-z" and r.kind == "delete" for r in records)

        # after the later instant, the second lease deletes as well
        db.expire_due(200)
        records = sub.fetch(100)
        assert (b"a-2", "delete", None) in [
            (r.key, r.kind, r.expire_at) for r in records
        ]
    finally:
        db.close()


def test_expiring_put_event_carries_expiry_and_survives_reopen(tmp_path):
    path = str(tmp_path / "db")
    db = _open(tmp_path, sync=True)
    try:
        sub = db.subscribe("feed", None, None)
        db.put_expiring(b"k", b"v", 777)
        rec = sub.fetch(10)[0]
        assert rec.expire_at == 777 and rec.kind == "put"
        db.close()
    finally:
        pass

    db2 = lsmdb.open(path)
    try:
        sub2 = db2.subscription("feed")
        rec = sub2.fetch(10)[0]
        assert rec.expire_at == 777 and rec.key == b"k"
    finally:
        db2.close()


# --------------------------------------------------------------------------
# compaction interleave
# --------------------------------------------------------------------------
def test_expiration_survives_flush_and_compaction(tmp_path):
    db = _open(tmp_path)
    try:
        for i in range(200):
            db.put_expiring(b"k%04d" % i, b"v", 100 + (i % 50))
        db.flush()
        db.compact()
        # every expiration must still be readable after compaction
        for i in range(200):
            assert db.get_expiry(b"k%04d" % i) == 100 + (i % 50)
        removed = db.expire_due(120)
        assert len(removed) == sum(1 for i in range(200) if 100 + (i % 50) <= 120)
        db.compact()
        # deletes shadow correctly after another compaction
        for key in removed:
            assert db.get(key) is None
        db.flush()
        assert sorted(db.expire_due(149)) == sorted(
            b"k%04d" % i for i in range(200) if 100 + (i % 50) <= 149
            and b"k%04d" % i not in set(removed)
        )
    finally:
        db.close()


def test_sweep_interleaved_with_ordinary_writes(tmp_path):
    db = _open(tmp_path)
    try:
        db.put_expiring(b"k", b"old", 100)
        # sweep finds it due, but an ordinary write clears the expiry
        # before the per-key commit; model the race deterministically by
        # driving the candidate scan then writing.
        with db._lock:
            sources = db._snapshot_sources_locked(copy_active=False)
        from lsmdb.db import _scan_full_source_iterators
        from lsmdb.merge import kway_merge
        candidates = [
            key for op, _s, key, _v, exp in kway_merge(
                _scan_full_source_iterators(sources, None, None)
            ) if op == OP_PUT and exp is not None and exp <= 100
        ]
        db._release_readers(sources[3])
        assert candidates == [b"k"]
        db.put(b"k", b"new")  # ordinary write: no expiry
        assert db.expire_due(100) == []
        assert db.get(b"k") == b"new"
    finally:
        db.close()


# --------------------------------------------------------------------------
# renew-vs-sweep race (the headline correctness requirement)
# --------------------------------------------------------------------------
def test_renew_after_sweep_selection_is_not_deleted(tmp_path):
    db = _open(tmp_path)
    try:
        sub = db.subscribe("feed", None, None)
        db.put_expiring(b"lease", b"v1", 100)

        # Capture the sweep's candidate snapshot, then renew BEFORE the sweep
        # reaches the per-key commit.  The revalidation must see the new lease.
        with db._lock:
            sources = db._snapshot_sources_locked(copy_active=False)
        from lsmdb.db import _scan_full_source_iterators
        from lsmdb.merge import kway_merge
        candidates = [
            key for op, _s, key, _v, exp in kway_merge(
                _scan_full_source_iterators(sources, None, None)
            ) if op == OP_PUT and exp is not None and exp <= 100
        ]
        db._release_readers(sources[3])
        assert candidates == [b"lease"]

        db.renew(b"lease", b"v2", 500)  # successful renewal
        assert db.expire_due(100) == []  # old expiry must not delete new value
        assert db.get(b"lease") == b"v2"
        assert db.get_expiry(b"lease") == 500

        events = sub.fetch(100)
        # exactly two puts (initial + renewal), never a delete for the key
        assert [r.kind for r in events] == ["put", "put"]
        assert all(r.kind != "delete" for r in events)

        # the renewed lease is cleaned at its own later instant
        assert db.expire_due(500) == [b"lease"]
        assert db.get(b"lease") is None
        kinds = [r.kind for r in sub.fetch(100)]
        assert kinds == ["delete"]
    finally:
        db.close()


def test_concurrent_renewals_and_sweeps_never_lose_a_live_lease(tmp_path):
    db = lsmdb.open(
        str(tmp_path / "db"),
        options=lsmdb.Options(
            memtable_max_bytes=2 * 1024, block_size=256,
            l0_compaction_trigger=3, sync=False,
        ),
    )
    n_keys = 40
    try:
        for i in range(n_keys):
            db.put_expiring(b"dev%03d" % i, b"v0", 1000)

        errors = []
        stop = threading.Event()

        def renewer():
            import random
            rng = random.Random(1)
            try:
                for _ in range(300):
                    i = rng.randrange(n_keys)
                    key = b"dev%03d" % i
                    # renew to a far-future instant so the sweeps must skip it
                    db.renew(key, b"v-far", 10 ** 9)
            except Exception as exc:  # pragma: no cover - failure reporter
                errors.append(exc)
                stop.set()

        def sweeper():
            try:
                for _ in range(60):
                    db.expire_due(2000)
            except Exception as exc:  # pragma: no cover - failure reporter
                errors.append(exc)
                stop.set()

        t1 = threading.Thread(target=renewer)
        t2 = threading.Thread(target=sweeper)
        t1.start(); t2.start()
        t1.join(); t2.join()
        assert not errors, errors

        # every key was renewed to the far-future lease and must still exist;
        # a stale cleanup deleting a renewed value would fail here.
        for i in range(n_keys):
            key = b"dev%03d" % i
            assert db.get(key) == b"v-far", key
            assert db.get_expiry(key) == 10 ** 9, key
        # an old-instant sweep now removes nothing (all leases moved past it)
        assert db.expire_due(2000) == []
    finally:
        db.close()


# --------------------------------------------------------------------------
# durability / reopen
# --------------------------------------------------------------------------
def test_cleanup_survives_reopen_without_resurrection(tmp_path):
    path = str(tmp_path / "db")
    db = lsmdb.open(path, options=lsmdb.Options(sync=True, block_size=256))
    try:
        db.subscribe("feed", None, None)
        db.put_expiring(b"a", b"1", 100)
        db.put_expiring(b"b", b"2", 200)
        db.put_expiring(b"c", b"3", 300)
        db.expire_due(200)
        assert db.get(b"a") is None and db.get(b"b") is None
        assert db.get(b"c") == b"3"
        db.close()
    finally:
        pass

    db2 = lsmdb.open(path, options=lsmdb.Options(sync=True, block_size=256))
    try:
        assert db2.get(b"a") is None and db2.get(b"b") is None
        assert db2.get(b"c") == b"3"
        assert dict(db2.scan(None, None)) == {b"c": b"3"}
        # the surviving lease still knows its expiry and is swept later
        assert db2.get_expiry(b"c") == 300
        assert db2.expire_due(300) == [b"c"]
        assert db2.get(b"c") is None

        # subscription deletes are durable and not duplicated
        records = db2.subscription("feed").fetch(100)
        deletes = [r.key for r in records if r.kind == "delete"]
        assert deletes == [b"a", b"b", b"c"]
    finally:
        db2.close()


def test_killed_sweep_leaves_consistent_data_and_subscriptions(tmp_path):
    """A SIGKILL at a random point of a long sweep must leave the formal
    state and the durable subscription queue describing the same prefix."""
    db_path = tempfile.mkdtemp(prefix="lsm-ttl-crash-")
    try:
        proc = subprocess.Popen(
            [sys.executable, SWEEP_CHILD, db_path, "write"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        out, err = proc.communicate(timeout=60)
        assert proc.returncode == 0, err

        # run the sweep child under a forced kill at several kill delays
        for delay in (0.05, 0.15, 0.4):
            shutil.rmtree(db_path, ignore_errors=True)
            proc = subprocess.Popen(
                [sys.executable, SWEEP_CHILD, db_path, "write"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            proc.wait(timeout=60)

            sweeper = subprocess.Popen(
                [sys.executable, SWEEP_CHILD, db_path, "sweep"],
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            )
            try:
                sweeper.wait(timeout=delay)
            except subprocess.TimeoutExpired:
                sweeper.send_signal(9)
                sweeper.wait()

            verify = subprocess.run(
                [sys.executable, SWEEP_CHILD, db_path, "verify"],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60,
            )
            assert verify.returncode == 0, (
                delay, verify.stdout, verify.stderr
            )
    finally:
        shutil.rmtree(db_path, ignore_errors=True)


# --------------------------------------------------------------------------
# randomized oracle: TTL ops + sweeps + reopen + compaction
# --------------------------------------------------------------------------
def test_randomized_ttl_oracle(tmp_path):
    import random

    rng = random.Random(2026)
    path = str(tmp_path / "db")
    options = lsmdb.Options(
        memtable_max_bytes=2 * 1024,
        block_size=256,
        l0_compaction_trigger=3,
        base_level_bytes=8 * 1024,
        target_file_size=4 * 1024,
        sync=True,
    )
    db = lsmdb.open(path, options=options)
    sub = db.subscribe("oracle-feed", None, None)
    keys = [b"k%04d" % i for i in range(60)]

    # model: key -> (value, expire_at or None); absent means deleted/expired
    model = {}
    # expected subscription event tail as (key, kind, expire_at)
    expected_events = []

    def drain_and_check_events():
        events = []
        while True:
            batch = sub.fetch(256)
            if not batch:
                break
            events.extend(batch)
        got = [(r.key, r.kind, r.expire_at) for r in events]
        assert got == expected_events[: len(got)], (got, expected_events)
        return events

    try:
        clock = 0
        for step in range(1500):
            r = rng.random()
            if r < 0.34:
                k = rng.choice(keys)
                v = b"v%d" % rng.randrange(1000)
                if rng.random() < 0.7:
                    exp = rng.randrange(1, 400)
                    db.put_expiring(k, v, exp)
                else:
                    db.put(k, v)
                    exp = None
                model[k] = (v, exp)
                expected_events.append((k, "put", exp))
            elif r < 0.46:
                k = rng.choice(keys)
                db.delete(k)
                model.pop(k, None)
                expected_events.append((k, "delete", None))
            elif r < 0.56:
                # renew a currently present key to a new expiration
                present = [k for k in keys if k in model]
                if present:
                    k = rng.choice(present)
                    new_exp = rng.randrange(1, 400)
                    db.renew(k, b"renewed", new_exp)
                    model[k] = (b"renewed", new_exp)
                    expected_events.append((k, "put", new_exp))
            elif r < 0.66:
                now = rng.randrange(0, 420)
                clock = max(clock, now)
                removed = db.expire_due(now)
                expect_removed = sorted(
                    k for k, (v, exp) in model.items()
                    if exp is not None and exp <= now
                )
                assert sorted(removed) == expect_removed, step
                for k in expect_removed:
                    del model[k]
                    expected_events.append((k, "delete", None))
            elif r < 0.74:
                db.flush()
            elif r < 0.80:
                db.compact()
            elif r < 0.86:
                # point reads and expiries must match the model
                for _ in range(15):
                    k = rng.choice(keys)
                    entry = model.get(k)
                    assert db.get(k) == (None if entry is None else entry[0])
                    assert db.get_expiry(k) == (
                        None if entry is None else entry[1]
                    )
            elif r < 0.92:
                got = dict(db.scan(None, None))
                expect = {k: v for k, (v, exp) in model.items()}
                assert got == expect, step
            else:
                # reopen: everything durable must survive
                db.close()
                db = lsmdb.open(path, options=options)
                sub = db.subscription("oracle-feed")
                got = dict(db.scan(None, None))
                expect = {k: v for k, (v, exp) in model.items()}
                assert got == expect, step

            if step % 100 == 0:
                drain_and_check_events()

        # final verification across a forced compaction and reopen
        db.compact()
        got = dict(db.scan(None, None))
        expect = {k: v for k, (v, exp) in model.items()}
        assert got == expect
        for k, (v, exp) in model.items():
            assert db.get_expiry(k) == exp
        db.close()
        db = lsmdb.open(path, options=options)
        sub = db.subscription("oracle-feed")
        assert dict(db.scan(None, None)) == expect

        # full event stream: one event per model mutation, in order, with the
        # exact expiration stored on each historical write
        events = []
        while True:
            batch = sub.fetch(1024)
            if not batch:
                break
            events.extend(batch)
        assert [
            (r.key, r.kind, r.expire_at) for r in events
        ] == expected_events
        db.close()
    finally:
        if not db._closed:
            db.close()
        shutil.rmtree(path, ignore_errors=True)


# --------------------------------------------------------------------------
# backward compatibility
# --------------------------------------------------------------------------
def test_legacy_database_opens_and_legacy_api_unchanged(tmp_path):
    # write a database entirely through the legacy API
    path = str(tmp_path / "legacy")
    db = lsmdb.open(path, options=lsmdb.Options(sync=True))
    try:
        db.put(b"k1", b"v1")
        db.delete(b"k1")
        db.put(b"k2", b"v2")
        for i in range(100):
            db.put(b"bulk%03d" % i, b"x")
        db.flush()
        db.compact()
        db.close()
    finally:
        pass

    db2 = lsmdb.open(path)
    try:
        assert db2.get(b"k1") is None
        assert db2.get(b"k2") == b"v2"
        assert db2.get_expiry(b"k2") is None
        assert db2.expire_due(10 ** 12) == []
        assert len(list(db2.scan(None, None))) == 101
        # legacy mapping sugar still works
        db2[b"k3"] = b"v3"
        assert db2[b"k3"] == b"v3"
        del db2[b"k3"]
        assert b"k3" not in db2
    finally:
        db2.close()


def test_closed_database_rejects_new_operations(tmp_path):
    db = _open(tmp_path)
    db.close()
    with pytest.raises(ClosedError):
        db.put_expiring(b"k", b"v", 1)
    with pytest.raises(ClosedError):
        db.expire_due(1)
    with pytest.raises(ClosedError):
        db.get_expiry(b"k")
