"""Tests for named restore points and key-range rollback."""

import os
import signal
import subprocess
import sys
import tempfile
import threading
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import lsmdb  # noqa: E402
import lsmdb.compaction as compaction  # noqa: E402
from lsmdb.errors import (  # noqa: E402
    InvalidRestorePointError,
    RestorePointExistsError,
    RestorePointNotFoundError,
    RollbackConflictError,
    RollbackPreviewError,
)


HERE = os.path.dirname(os.path.abspath(__file__))


def _options(**overrides):
    opts = dict(
        memtable_max_bytes=1024,
        block_size=256,
        l0_compaction_trigger=100,
        base_level_bytes=1 << 30,
        target_file_size=1 << 20,
        sync=True,
        compaction="hybrid",
    )
    opts.update(overrides)
    return lsmdb.Options(**opts)


def _u(value):
    return int(value).to_bytes(8, "big")


def _seed(db, n=20, prefix=b"dev-"):
    for i in range(n):
        db.put(prefix + _u(i), b"orig-%03d" % i)


# ---------------------------------------------------------------------------
# restore points
# ---------------------------------------------------------------------------
def test_restore_point_is_fixed_and_name_cannot_be_reused(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"a", b"1")
        db.put(b"b", b"2")
        point = db.create_restore_point("snap")

        db.put(b"a", b"changed")
        db.delete(b"b")
        db.put(b"c", b"new")
        # Compaction and further writes must not touch the fixed values.
        db.flush()
        db.compact()

        assert point.name == "snap"
        assert point.get(b"a") == b"1"
        assert point.get(b"b") == b"2"
        assert point.get(b"c") is None
        assert dict(point.scan(None, None)) == {b"a": b"1", b"b": b"2"}
        assert point.entry_count == 2

        with pytest.raises(RestorePointExistsError):
            db.create_restore_point("snap")
        # The rejected attempt must not have altered the original.
        assert point.get(b"a") == b"1"
        assert db.restore_point("snap").get(b"a") == b"1"
    finally:
        db.close()


def test_restore_point_survives_compaction_close_and_reopen(tmp_path):
    path = str(tmp_path)
    db = lsmdb.open(path, options=_options())
    try:
        _seed(db, 50)
        db.put(b"config", b"good")
        db.flush()
        db.create_restore_point("before-bad-edit")
        # Corrupt a batch of configuration.
        for i in range(10):
            db.put(b"dev-" + _u(i), b"bad-%03d" % i)
        db.delete(b"config")
        db.compact()
    finally:
        db.close()

    db = lsmdb.open(path, options=_options())
    try:
        point = db.restore_point("before-bad-edit")
        assert point.get(b"config") == b"good"
        assert point.get(b"dev-" + _u(3)) == b"orig-003"
        assert len(list(point.scan(None, None))) == 51
        assert db.list_restore_points() == ["before-bad-edit"]
    finally:
        db.close()


def test_restore_point_excludes_round_overrides(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"cal", b"formal")
        db.register_overrides({b"cal": b"trial"}, 1, 10)
        db.advance_round(1)
        assert db.get(b"cal") == b"trial"
        point = db.create_restore_point("rp")
        assert point.get(b"cal") == b"formal"  # formal data only
        assert dict(db.scan(None, None)) == {b"cal": b"trial"}
    finally:
        db.close()


def test_restore_point_validation_and_missing_name(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        for bad in ("", b"", 123, None, object()):
            with pytest.raises((InvalidRestorePointError, TypeError)):
                db.create_restore_point(bad)
        with pytest.raises(RestorePointNotFoundError):
            db.restore_point("nope")
        with pytest.raises(RestorePointNotFoundError):
            db.preview_rollback("nope", b"", b"\xff")
    finally:
        db.close()


# ---------------------------------------------------------------------------
# preview contents
# ---------------------------------------------------------------------------
def test_preview_lists_add_replace_delete_by_key(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"keep", b"same")
        db.put(b"replace", b"old")
        db.put(b"remove", b"gone")
        db.create_restore_point("rp")

        db.put(b"keep", b"same")          # identical value -> no change
        db.put(b"replace", b"new")        # replace
        db.delete(b"remove")              # absent now -> add back
        db.put(b"add", b"fresh")          # new since point -> delete

        preview = db.preview_rollback("rp", b"", b"\xff")
        changes = {change.key: change for change in preview.changes}

        assert set(changes) == {b"replace", b"remove", b"add"}
        assert changes[b"replace"].kind == "replace"
        assert changes[b"replace"].before == b"new"
        assert changes[b"replace"].after == b"old"
        assert changes[b"remove"].kind == "add"
        assert changes[b"remove"].before is None
        assert not changes[b"remove"].before_present
        assert changes[b"remove"].after == b"gone"
        assert changes[b"add"].kind == "delete"
        assert changes[b"add"].before == b"fresh"
        assert changes[b"add"].after is None
        assert not changes[b"add"].after_present

        # Keys are sorted in raw byte order.
        keys = [change.key for change in preview]
        assert keys == sorted(keys)
        assert preview.change_count == 3
        assert preview.has_changes
    finally:
        db.close()


def test_preview_respects_half_open_interval(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        for i in range(10):
            db.put(_u(i), b"v%d" % i)
        db.create_restore_point("rp")
        for i in range(10):
            db.put(_u(i), b"changed")

        preview = db.preview_rollback("rp", _u(2), _u(6))
        assert [change.key for change in preview] == [
            _u(i) for i in range(2, 6)
        ]
        # Keyword/range forms agree.
        assert db.preview_rollback("rp", lo=_u(2), hi=_u(6)).change_count == 4
        assert db.preview_rollback(
            "rp", range=(_u(2), _u(6))
        ).change_count == 4
        with pytest.raises(InvalidRestorePointError):
            db.preview_rollback("rp", _u(6), _u(2))
    finally:
        db.close()


def test_preview_empty_when_nothing_differs(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"a", b"1")
        db.create_restore_point("rp")
        preview = db.preview_rollback("rp", None, None)
        assert preview.changes == []
        assert preview.is_empty
    finally:
        db.close()


# ---------------------------------------------------------------------------
# confirming a rollback
# ---------------------------------------------------------------------------
def test_confirm_restores_interval_only(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        for i in range(10):
            db.put(_u(i), b"orig-%d" % i)
        db.create_restore_point("rp")

        # In-interval damage.
        for i in range(3, 7):
            db.put(_u(i), b"bad-%d" % i)
        db.delete(_u(4))
        db.put(_u(5) + b"\x00extra", b"inserted")  # inside [3, 8)
        # Out-of-interval change that must survive.
        db.put(_u(9), b"outside-new")

        preview = db.preview_rollback("rp", _u(3), _u(8))
        result = preview.confirm()
        assert result.applied == preview.change_count

        # Interval is back to the restore point.
        for i in range(3, 8):
            assert db.get(_u(i)) == b"orig-%d" % i
        assert db.get(_u(5) + b"\x00extra") is None
        # Outside the interval is untouched.
        assert db.get(_u(9)) == b"outside-new"
        assert db.get(_u(2)) == b"orig-2"
        assert preview.consumed
    finally:
        db.close()


def test_confirm_is_atomic_single_wal_frame(tmp_path):
    db = lsmdb.open(
        str(tmp_path), options=_options(memtable_max_bytes=1 << 20)
    )
    try:
        for i in range(30):
            db.put(_u(i), b"orig-%d" % i)
        db.create_restore_point("rp")
        for i in range(30):
            db.put(_u(i), b"bad-%d" % i)

        wal_path = db._wal.path
        size_before = os.path.getsize(wal_path) if os.path.exists(wal_path) else 0
        preview = db.preview_rollback("rp", None, None)
        assert preview.change_count == 30
        preview.confirm()
        size_after = os.path.getsize(wal_path)
        # One frame: header (8 bytes) plus all records; not 30 frames.
        payload_bytes = sum(
            len(lsmdb.record.encode(
                lsmdb.record.OP_PUT, 0, _u(i), b"orig-%d" % i
            ))
            for i in range(30)
        )
        assert size_after - size_before == 8 + payload_bytes
    finally:
        db.close()


def test_confirmed_rollback_visible_to_reopen_and_new_tx(tmp_path):
    path = str(tmp_path)
    db = lsmdb.open(path, options=_options())
    try:
        for i in range(10):
            db.put(_u(i), b"orig-%d" % i)
        db.create_restore_point("rp")
        for i in range(10):
            db.put(_u(i), b"bad-%d" % i)
        db.flush()
        db.compact()
        old_tx = db.read_transaction()   # opened after damage, before rollback

        preview = db.preview_rollback("rp", _u(0), _u(5))
        preview.confirm()

        # Already-open read transaction keeps its own old view...
        assert old_tx.get(_u(0)) == b"bad-0"
        # ...a later one sees the complete rollback result.
        new_tx = db.read_transaction()
        for i in range(5):
            assert new_tx.get(_u(i)) == b"orig-%d" % i
        for i in range(5, 10):
            assert new_tx.get(_u(i)) == b"bad-%d" % i
        old_tx.close()
        new_tx.close()
    finally:
        db.close()

    db = lsmdb.open(path, options=_options())
    try:
        for i in range(5):
            assert db.get(_u(i)) == b"orig-%d" % i
        for i in range(5, 10):
            assert db.get(_u(i)) == b"bad-%d" % i
    finally:
        db.close()


def test_rollback_emits_subscription_changes_without_equal_values(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        for i in range(8):
            db.put(_u(i), b"orig-%d" % i)
        db.create_restore_point("rp")
        sub = db.subscribe("watcher", _u(0), _u(8))

        for i in range(8):
            db.put(_u(i), b"bad-%d" % i)
        sub.fetch(100)  # consume the damage events

        # Damage only keys 1..4; 0,5,6,7 stay equal.
        preview = db.preview_rollback("rp", _u(1), _u(5))
        preview.confirm()

        batch = sub.fetch(100)
        assert {r.key for r in batch} == {_u(1), _u(2), _u(3), _u(4)}
        for record in batch:
            assert record.is_put
            assert record.value.startswith(b"orig-")
        # Values that were already equal produce no change records.
        assert sub.fetch(100) == []
    finally:
        db.close()


def test_confirm_uses_restore_point_values_not_original_view(tmp_path):
    """A second, later write to the same bad value is still restored."""
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"k", b"good")
        db.create_restore_point("rp")
        db.put(b"k", b"bad1")
        db.put(b"k", b"bad2")
        preview = db.preview_rollback("rp", None, None)
        assert [(c.key, c.before, c.after) for c in preview] == [
            (b"k", b"bad2", b"good")
        ]
        preview.confirm()
        assert db.get(b"k") == b"good"
    finally:
        db.close()


# ---------------------------------------------------------------------------
# conflict detection
# ---------------------------------------------------------------------------
def test_conflict_on_insert_then_delete_to_same_value(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"k", b"orig")
        db.create_restore_point("rp")
        db.put(b"k", b"bad")
        preview = db.preview_rollback("rp", None, None)
        assert preview.changes[0].before == b"bad"

        # A write land that ends up equal to the previewed state is still a
        # conflict: the preview's view is no longer the current history.
        db.put(b"k", b"orig")
        with pytest.raises(RollbackConflictError):
            preview.confirm()
        assert db.get(b"k") == b"orig"
    finally:
        db.close()


def test_conflict_on_insert_then_delete_returning_to_absent(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"k", b"orig")
        db.create_restore_point("rp")
        preview = db.preview_rollback("rp", None, None)
        # Preview captured k=orig and needs no change.  Touch then remove a
        # brand-new key inside the interval; even though the net state is the
        # same, the preview must report a conflict.
        db.put(b"tmp", b"x")
        db.delete(b"tmp")
        with pytest.raises(RollbackConflictError):
            preview.confirm()
    finally:
        db.close()


def test_conflict_after_compaction_of_the_intervening_write(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        for i in range(10):
            db.put(_u(i), b"orig-%d" % i)
        db.create_restore_point("rp")
        for i in range(10):
            db.put(_u(i), b"bad-%d" % i)
        preview = db.preview_rollback("rp", _u(2), _u(8))

        # Rewrite back to the previewed values, then compact them away.
        for i in range(10):
            db.put(_u(i), b"orig-%d" % i)
        db.compact()

        with pytest.raises(RollbackConflictError):
            preview.confirm()
        # Nothing was rolled back and data is intact.
        for i in range(10):
            assert db.get(_u(i)) == b"orig-%d" % i
    finally:
        db.close()


def test_no_conflict_when_only_outside_interval_changes(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        for i in range(10):
            db.put(_u(i), b"orig-%d" % i)
        db.create_restore_point("rp")
        for i in range(10):
            db.put(_u(i), b"bad-%d" % i)
        preview = db.preview_rollback("rp", _u(2), _u(6))

        db.put(_u(0), b"outside")
        db.put(_u(9), b"outside")
        db.put(b"zzz", b"outside")
        db.compact()

        preview.confirm()
        for i in range(2, 6):
            assert db.get(_u(i)) == b"orig-%d" % i
        assert db.get(_u(0)) == b"outside"
        assert db.get(_u(9)) == b"outside"
        assert db.get(b"zzz") == b"outside"
    finally:
        db.close()


def test_confirmed_rollback_conflicts_other_outstanding_preview(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(_u(1), b"orig")
        db.create_restore_point("rp")
        db.put(_u(1), b"bad")
        first = db.preview_rollback("rp", _u(0), _u(10))
        second = db.preview_rollback("rp", _u(0), _u(10))

        first.confirm()
        assert db.get(_u(1)) == b"orig"
        # The confirmed rollback is a formal write that overlaps the second
        # preview's interval.
        with pytest.raises(RollbackConflictError):
            second.confirm()
        assert db.get(_u(1)) == b"orig"
    finally:
        db.close()


def test_concurrent_write_during_preview_is_tracked(tmp_path, monkeypatch):
    """A write landing while the preview diff is being computed conflicts."""
    import lsmdb.db as db_mod

    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(_u(1), b"orig")
        db.create_restore_point("rp")
        db.put(_u(1), b"bad")

        orig = db_mod.compute_changes
        state = {"done": False}

        def racing(*args, **kwargs):
            if not state["done"]:
                state["done"] = True
                db.put(_u(1), b"bad-again")
            return orig(*args, **kwargs)

        monkeypatch.setattr(db_mod, "compute_changes", racing)
        preview = db.preview_rollback("rp", _u(0), _u(10))
        with pytest.raises(RollbackConflictError):
            preview.confirm()
        assert db.get(_u(1)) == b"bad-again"
    finally:
        db.close()


def test_no_conflict_when_only_rounds_or_compaction_change(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        for i in range(10):
            db.put(_u(i), b"orig-%d" % i)
        db.create_restore_point("rp")
        for i in range(10):
            db.put(_u(i), b"bad-%d" % i)
        preview = db.preview_rollback("rp", _u(2), _u(6))

        db.register_overrides({_u(3): b"trial"}, 1, 10)
        db.advance_round(1)
        db.flush()
        db.compact()

        preview.confirm()  # rounds/compaction alone never conflict
        # Overrides still mask the formal rollback at the current round.
        assert db.get(_u(3)) == b"trial"
        db.advance_round(10)
        for i in range(2, 6):
            assert db.get(_u(i)) == b"orig-%d" % i
    finally:
        db.close()


def test_conflict_leaves_subscription_progress_untouched(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(_u(1), b"orig")
        db.create_restore_point("rp")
        sub = db.subscribe("s", _u(0), _u(10))
        db.put(_u(1), b"bad")
        delivered = sub.fetch(10)
        sub.ack(delivered[-1].position)
        assert sub.ack_position == 1

        preview = db.preview_rollback("rp", _u(0), _u(10))
        db.put(_u(1), b"orig")   # normal formal write -> one normal event
        with pytest.raises(RollbackConflictError):
            preview.confirm()

        # The normal write event is delivered; no additional rollback-created
        # events were enqueued and ack progress is untouched.
        assert sub.ack_position == 1
        remaining = sub.fetch(10)
        assert len(remaining) == 1
        assert remaining[0].value == b"orig"
        assert sub.fetch(10) == []
        assert db.get(_u(1)) == b"orig"
    finally:
        db.close()


def test_repreview_after_conflict_then_confirm(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"k", b"orig")
        db.create_restore_point("rp")
        db.put(b"k", b"bad")
        stale = db.preview_rollback("rp", None, None)
        db.put(b"k", b"bad2")
        with pytest.raises(RollbackConflictError):
            stale.confirm()

        fresh = db.preview_rollback("rp", None, None)
        assert fresh.changes[0].before == b"bad2"
        fresh.confirm()
        assert db.get(b"k") == b"orig"
    finally:
        db.close()


# ---------------------------------------------------------------------------
# preview lifetime / paging
# ---------------------------------------------------------------------------
def test_preview_only_valid_in_producing_open(tmp_path):
    path = str(tmp_path)
    db = lsmdb.open(path, options=_options())
    try:
        db.put(b"k", b"orig")
        db.create_restore_point("rp")
        db.put(b"k", b"bad")
        preview = db.preview_rollback("rp", None, None)
    finally:
        db.close()

    db2 = lsmdb.open(path, options=_options())
    try:
        with pytest.raises(RollbackPreviewError):
            preview.confirm()
        # A fresh preview in this open works.
        preview2 = db2.preview_rollback("rp", None, None)
        preview2.confirm()
        assert db2.get(b"k") == b"orig"
    finally:
        db2.close()


def test_preview_confirmed_only_once_and_discard(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"k", b"orig")
        db.create_restore_point("rp")
        db.put(b"k", b"bad")

        discarded = db.preview_rollback("rp", None, None)
        discarded.discard()
        with pytest.raises(RollbackPreviewError):
            discarded.confirm()

        preview = db.preview_rollback("rp", None, None)
        preview.confirm()
        with pytest.raises(RollbackPreviewError):
            preview.confirm()
    finally:
        db.close()


# ---------------------------------------------------------------------------
# concurrency: reads/compaction proceed during preview and confirmation
# ---------------------------------------------------------------------------
def test_reads_and_out_of_interval_writes_proceed_while_awaiting_confirm(
    tmp_path,
):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"a", b"orig")
        db.create_restore_point("rp")
        db.put(b"a", b"bad")
        preview = db.preview_rollback("rp", b"a", b"b")

        # Ordinary point reads, scans, writes and transactions all proceed.
        assert db.get(b"a") == b"bad"
        assert dict(db.scan(None, None))[b"a"] == b"bad"
        db.put(b"z", b"outside")
        tx = db.read_transaction()
        assert tx.get(b"a") == b"bad"

        preview.confirm()
        assert db.get(b"a") == b"orig"
        assert db.get(b"z") == b"outside"
        # The transaction opened before the rollback keeps its own view.
        assert tx.get(b"a") == b"bad"
        tx.close()
    finally:
        db.close()


def test_preview_and_confirmation_allow_concurrent_compaction_and_io(
    tmp_path, monkeypatch
):
    path = str(tmp_path)
    orig_execute = compaction.execute_merge
    started = threading.Event()
    release = threading.Event()
    errors = []

    def slow_execute(*args, **kwargs):
        started.set()
        if not release.wait(15):
            errors.append("compaction barrier timed out")
        return orig_execute(*args, **kwargs)

    monkeypatch.setattr(compaction, "execute_merge", slow_execute)

    db = lsmdb.open(path, options=_options())
    compact_thread = None
    try:
        for batch in range(5):
            for i in range(100):
                db.put(b"k%06d" % (batch * 100 + i), b"v" * 20)
            db.flush()
        db.put(_u(3), b"orig")
        db.put(_u(4), b"orig")
        db.flush()
        db.create_restore_point("rp")
        db.put(_u(3), b"bad")
        db.put(_u(4), b"bad")
        db.flush()

        preview = db.preview_rollback("rp", _u(3), _u(5))
        assert preview.change_count == 2

        compact_thread = threading.Thread(target=lambda: db.compact())
        compact_thread.start()
        assert started.wait(5), "compaction did not start"

        # Writes and reads outside the interval complete during compaction.
        t0 = time.monotonic()
        db.put(b"zzz", b"outside")
        db.get(b"k000001")
        assert time.monotonic() - t0 < 10

        release.set()
        compact_thread.join(20)
        assert not compact_thread.is_alive()

        preview.confirm()
        assert db.get(_u(3)) == b"orig"
        assert db.get(_u(4)) == b"orig"
    finally:
        release.set()
        if compact_thread is not None:
            compact_thread.join(5)
        db.close()
    assert not errors, errors


def test_two_read_transactions_span_compaction_and_rollback(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        for i in range(200):
            db.put(b"k%04d" % i, b"v%04d" % i)
        db.put(_u(5), b"orig")
        db.flush()
        db.create_restore_point("rp")

        tx_before = db.read_transaction()
        db.put(_u(5), b"bad")
        tx_after = db.read_transaction()
        db.flush()
        db.compact()

        preview = db.preview_rollback("rp", _u(5), _u(6))
        preview.confirm()
        db.compact()

        assert tx_before.get(_u(5)) == b"orig"
        assert tx_after.get(_u(5)) == b"bad"
        assert db.get(_u(5)) == b"orig"
        tx_before.close()
        tx_after.close()
    finally:
        db.close()


# ---------------------------------------------------------------------------
# crash atomicity of confirmation
# ---------------------------------------------------------------------------
CRASH_CHILD = os.path.join(HERE, "restore_crash_child.py")


def _copy_tree(src, dst):
    for name in os.listdir(src):
        s = os.path.join(src, name)
        d = os.path.join(dst, name)
        if os.path.isdir(s):
            import shutil as _shutil
            _shutil.copytree(s, d)
        else:
            import shutil as _shutil
            _shutil.copy2(s, d)


def test_every_partial_wal_offset_of_confirmation_is_all_or_nothing(tmp_path):
    """Sweep cut offsets across the whole confirmation frame.

    Every byte boundary must recover as *either* the pre-confirmation damaged
    state or the fully restored state — never a partial mix — and the restore
    point must always survive.
    """
    import shutil

    base = tempfile.mkdtemp(prefix="restore-sweep-base-")
    opt = _options(memtable_max_bytes=1 << 20)
    try:
        db = lsmdb.open(base, options=opt)
        for i in range(20):
            db.put(_u(i), b"orig-%d" % i)
        db.create_restore_point("rp")
        for i in range(20):
            db.put(_u(i), b"bad-%d" % i)
        db.flush()
        wal_path = db._wal.path
        wal_name = os.path.basename(wal_path)
        offset_before = os.path.getsize(wal_path)
        db.preview_rollback("rp", None, None).confirm()
        offset_after = os.path.getsize(wal_path)
        frame = open(wal_path, "rb").read()[offset_before:offset_after]
        db._wal.close()
        db._release_lock()
        db._closed = True

        # Check frame boundaries plus a stride through the body.
        cuts = sorted(set(
            [0, 1, 4, 7, len(frame) - 1, len(frame)]
            + list(range(8, len(frame), 53))
        ))
        for cut in cuts:
            work = tempfile.mkdtemp(prefix="restore-sweep-work-")
            try:
                _copy_tree(base, work)
                with open(os.path.join(work, wal_name), "ab") as handle:
                    handle.write(frame[:cut])
                db2 = lsmdb.open(work, options=opt)
                try:
                    values = [db2.get(_u(i)) for i in range(20)]
                    all_bad = all(
                        v == b"bad-%d" % i for i, v in enumerate(values)
                    )
                    all_good = all(
                        v == b"orig-%d" % i for i, v in enumerate(values)
                    )
                    assert all_bad or all_good, (
                        "cut=%d produced a partial rollback: %r"
                        % (cut, values[:8])
                    )
                    assert (
                        db2.restore_point("rp").get(_u(0)) == b"orig-0"
                    )
                finally:
                    db2.close()
            finally:
                shutil.rmtree(work, ignore_errors=True)
    finally:
        try:
            db.close()
        except Exception:
            pass
        shutil.rmtree(base, ignore_errors=True)


def test_partial_wal_write_of_confirmation_is_all_or_nothing(tmp_path):
    """Truncate the confirm frame to simulate a crash mid-rollback write.

    The whole rollback lives in ONE WAL frame, so a torn frame recovers as no
    rollback at all (the prior damaged data remains); a complete frame recovers
    the whole rollback.
    """
    path = str(tmp_path)
    opt = _options(memtable_max_bytes=1 << 20)
    db = lsmdb.open(path, options=opt)
    try:
        for i in range(20):
            db.put(_u(i), b"orig-%d" % i)
        db.create_restore_point("rp")
        for i in range(20):
            db.put(_u(i), b"bad-%d" % i)
        db.flush()
        # Capture the WAL offset before the confirmation frame.
        wal_path = db._wal.path
        offset_before = os.path.getsize(wal_path)
        preview = db.preview_rollback("rp", None, None)
        preview.confirm()
        offset_after = os.path.getsize(wal_path)
        assert offset_after > offset_before

        # Simulate power-loss mid-frame: cut the confirmation frame in half.
        cut = offset_before + (offset_after - offset_before) // 2
        db._wal.close()
        db._release_lock()
        db._closed = True
        fd = os.open(wal_path, os.O_RDWR)
        os.ftruncate(fd, cut)
        os.close(fd)
    finally:
        try:
            db.close()
        except Exception:
            pass

    db2 = lsmdb.open(path, options=opt)
    try:
        # The torn frame commits nothing: the damaged values remain intact.
        for i in range(20):
            assert db2.get(_u(i)) == b"bad-%d" % i
        # The restore point itself is still intact after the crash.
        assert db2.restore_point("rp").get(_u(0)) == b"orig-0"
        # And a new preview can now confirm cleanly.
        db2.preview_rollback("rp", None, None).confirm()
        for i in range(20):
            assert db2.get(_u(i)) == b"orig-%d" % i
    finally:
        db2.close()


def test_randomized_rollback_matches_oracle(tmp_path):
    import random

    rng = random.Random(2024)
    db = lsmdb.open(
        str(tmp_path), options=_options(memtable_max_bytes=2048)
    )
    try:
        keys = [b"k%03d" % i for i in range(60)]
        oracle = {}
        for i in range(200):
            key = rng.choice(keys)
            if rng.random() < 0.7:
                value = b"v%d" % rng.randint(0, 5)
                db.put(key, value)
                oracle[key] = value
            else:
                db.delete(key)
                oracle.pop(key, None)
        point_oracle = dict(oracle)
        db.create_restore_point("rp")
        db.flush()
        db.compact()

        for i in range(200):
            key = rng.choice(keys)
            if rng.random() < 0.6:
                value = b"w%d" % rng.randint(0, 3)
                db.put(key, value)
                oracle[key] = value
            else:
                db.delete(key)
                oracle.pop(key, None)
        current = dict(oracle)

        for _ in range(15):
            a, b = rng.choice(keys), rng.choice(keys)
            lo, hi = (a, b) if a < b else (b, a)
            expected_changes = {}
            for key in keys:
                if not (lo <= key < hi):
                    continue
                before = current.get(key)
                after = point_oracle.get(key)
                if before == after:
                    continue
                expected_changes[key] = (before, after)
            preview = db.preview_rollback("rp", lo, hi)
            got = {c.key: (c.before, c.after) for c in preview.changes}
            assert got == expected_changes, (lo, hi)
            preview.confirm()
            for key in keys:
                if lo <= key < hi:
                    if key in point_oracle:
                        current[key] = point_oracle[key]
                    else:
                        current.pop(key, None)
            assert dict(db.scan(None, None)) == current
    finally:
        db.close()


def test_no_restore_metadata_for_unused_database(tmp_path):
    path = str(tmp_path / "plain")
    db = lsmdb.open(path, options=_options())
    try:
        db.put(b"a", b"1")
    finally:
        db.close()
    assert not os.path.exists(os.path.join(path, "restore_points"))


CRASH_CHILD = os.path.join(HERE, "restore_crash_child.py")


def _run_crash_child_and_kill(db_path, ack_path, kill_after):
    proc = subprocess.Popen(
        [sys.executable, CRASH_CHILD, db_path, ack_path],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )
    time.sleep(kill_after)
    if proc.poll() is None:
        proc.send_signal(signal.SIGKILL)
    proc.wait()


def _read_tags(ack_path):
    tags = []
    with open(ack_path, "rb") as f:
        for raw in f:
            raw = raw.strip()
            if raw:
                tags.append(raw)
    return tags


@pytest.mark.parametrize(
    "kill_after",
    [0.05, 0.45, 0.60, 0.63, 0.66, 0.69, 0.72, 0.75, 0.85, 1.00],
)
def test_sigkill_during_confirmation_never_leaves_partial_rollback(
    tmp_path, kill_after
):
    db_path = str(tmp_path / "db")
    ack_path = str(tmp_path / "ack.log")
    open(ack_path, "wb").close()
    _run_crash_child_and_kill(db_path, ack_path, kill_after)
    tags = _read_tags(ack_path)

    db = lsmdb.open(db_path, options=_options())
    try:
        n = 40
        if "snap" not in db.list_restore_points():
            # Killed before the restore point was durably created: only
            # ordinary setup writes can be present, nothing to assert about
            # rollback atomicity here.
            return
        # A crash cannot damage the fixed restore point.
        assert db.restore_point("snap").get(_u(0)) == b"orig-000"

        values = [db.get(_u(i)) for i in range(n)]
        all_bad = all(v == b"bad-%03d" % i for i, v in enumerate(values))
        all_good = all(v == b"orig-%03d" % i for i, v in enumerate(values))
        if b"damaged" in tags:
            # Every orig key is present and either damaged or fully restored;
            # a partial rollback (mix of orig and bad within the interval)
            # must never survive.
            assert all(v is not None for v in values), values[:5]
            assert all_bad or all_good, (
                "partial rollback survived a SIGKILL: %r" % (values[:5],)
            )
        if b"confirmed" in tags:
            # Confirmation was acknowledged; the rollback must be complete.
            assert all_good, values[:5]

        # A preview after recovery is always consistent and confirmable, and it
        # restores the whole interval to the restore point.
        fresh = db.preview_rollback("snap", None, None)
        fresh.confirm()
        values = [db.get(_u(i)) for i in range(n)]
        assert all(v == b"orig-%03d" % i for i, v in enumerate(values))
    finally:
        db.close()


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print("PASS", name)
    print("ALL restore-point tests passed")
