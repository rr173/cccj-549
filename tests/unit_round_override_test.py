"""Tests for explicit sampling rounds and round-scoped overrides."""

import os
import sys
import threading
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import lsmdb  # noqa: E402
import lsmdb.compaction as compaction  # noqa: E402
from lsmdb.errors import InvalidRoundError, OverlayError  # noqa: E402


def _options(**overrides):
    opts = dict(
        memtable_max_bytes=1024,
        block_size=256,
        l0_compaction_trigger=100,
        base_level_bytes=1 << 30,
        target_file_size=1 << 20,
        sync=False,
        compaction="hybrid",
    )
    opts.update(overrides)
    return lsmdb.Options(**opts)


def test_initial_round_and_batch_validation(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        assert db.current_round() == 0
        assert db.current_round == 0
        assert db.round() == 0
        assert db.round == 0

        with pytest.raises(OverlayError):
            db.register_overrides([], 1, 2)
        with pytest.raises(OverlayError):
            db.register_overrides([(b"k", b"a"), (b"k", b"b")], 1, 2)
        with pytest.raises(OverlayError):
            db.register_overrides({b"k": b"v"}, 0, 2)
        with pytest.raises(OverlayError):
            db.register_overrides({b"k": b"v"}, 2, 2)
        with pytest.raises(InvalidRoundError):
            db.advance_round(-1)

        # Re-submitting the current round is legal and durable-visible.
        db.advance_round(0)
        assert db.current_round() == 0
        db.advance_round(1)
        with pytest.raises(InvalidRoundError):
            db.advance_round(0)
        assert db.current_round() == 1
    finally:
        db.close()


def test_override_lifecycle_and_latest_formal_after_expiry(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"k", b"formal-0")
        db.put(b"plain", b"plain-value")
        seq = db.register_overrides(
            {b"k": b"trial", b"trial-only": b"x"}, start_round=1, end_round=3
        )
        assert isinstance(seq, int) and seq > 0

        db.advance_round(1)
        assert db.get(b"k") == b"trial"
        assert db.get(b"trial-only") == b"x"
        assert db.get(b"plain") == b"plain-value"
        assert db.get(b"missing", b"default") == b"default"

        # Formal writes continue to mutate the formal layer while overrides
        # mask the same key at the current round.
        db.put(b"k", b"formal-1")
        db.delete(b"plain")
        assert db.get(b"k") == b"trial"
        assert db.get(b"plain") is None  # formal delete is visible for unoverlaid key

        db.advance_round(2)
        assert db.get(b"k") == b"trial"  # [1, 3)

        db.advance_round(3)  # end round is the expiration instant
        assert db.get(b"k") == b"formal-1"
        assert db.get(b"trial-only") is None
        assert db.get(b"plain") is None
        assert dict(db.scan()) == {b"k": b"formal-1"}
    finally:
        db.close()


def test_priority_by_start_then_submission(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"k", b"formal")
        db.register_overrides([(b"k", b"A"), (b"first-only", b"1")], 1, 10)
        db.register_overrides([(b"k", b"B")], 1, 6)
        db.register_overrides([(b"k", b"C")], 2, 10)

        db.advance_round(1)
        assert db.get(b"k") == b"B"  # same start: later registration wins
        assert db.get(b"first-only") == b"1"

        db.advance_round(2)
        assert db.get(b"k") == b"C"  # larger start wins over submission order

        db.advance_round(6)
        assert db.get(b"k") == b"C"  # start=1/end=6 batch has expired

        db.advance_round(10)
        assert db.get(b"k") == b"formal"
        assert db.get(b"first-only") is None
    finally:
        db.close()


def test_scan_merges_overlays_in_byte_order_and_ranges(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"a", b"formal-a")
        db.put(b"b", b"formal-b")
        db.put(b"c", b"formal-c")
        db.delete(b"d")
        db.put(b"d", b"formal-d")
        db.delete(b"d")
        db.register_overrides(
            [(b"b", b"overlay-b"), (b"m", b"overlay-m"), (b"\xff", b"binary")],
            1,
            5,
        )
        db.advance_round(1)

        full = list(db.scan())
        assert [k for k, _ in full] == sorted(k for k, _ in full)
        assert dict(full) == {
            b"a": b"formal-a",
            b"b": b"overlay-b",
            b"c": b"formal-c",
            b"m": b"overlay-m",
            b"\xff": b"binary",
        }

        assert list(db.scan(b"b", b"m")) == [
            (b"b", b"overlay-b"),
            (b"c", b"formal-c"),
        ]
        assert list(db.scan(b"b", b"c")) == [
            (b"b", b"overlay-b"),
        ]
        assert list(db.scan(b"", b"c")) == [
            (b"a", b"formal-a"),
            (b"b", b"overlay-b"),
        ]
        assert list(db.scan(b"m", None)) == [
            (b"m", b"overlay-m"),
            (b"\xff", b"binary"),
        ]

        db.advance_round(5)
        assert dict(db.scan()) == {
            b"a": b"formal-a",
            b"b": b"formal-b",
            b"c": b"formal-c",
        }
    finally:
        db.close()


def test_read_transaction_is_fixed_at_open_even_for_lazy_reads(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        db.put(b"snap", b"v0")
        db.put(b"later", b"old")
        db.delete(b"later")

        old_tx = db.read_transaction()
        assert old_tx.round == 0

        db.register_overrides({b"snap": b"trial"}, 1, 10)
        db.advance_round(1)
        db.put(b"snap", b"v1")
        db.put(b"new", b"new-value")

        new_tx = db.begin_read()
        assert isinstance(new_tx, lsmdb.ReadTransaction)
        assert new_tx.round == 1

        # First point reads happen after all the mutations.
        assert old_tx.get(b"snap") == b"v0"
        assert old_tx.get(b"new") is None
        assert old_tx.get(b"later") is None
        assert new_tx.get(b"snap") == b"trial"
        assert new_tx.get(b"new") == b"new-value"

        old_items = dict(old_tx.scan())
        new_items = dict(new_tx.scan())
        assert old_items == {b"snap": b"v0"}
        assert new_items == {b"snap": b"trial", b"new": b"new-value"}

        db.advance_round(10)
        assert db.get(b"snap") == b"v1"
        assert old_tx.get(b"snap") == b"v0"
        assert new_tx.get(b"snap") == b"trial"

        with old_tx:
            assert old_tx[b"snap"] == b"v0"
        with pytest.raises(lsmdb.ClosedError):
            old_tx.get(b"snap")
        new_tx.close()
    finally:
        db.close()


def test_alternative_api_shapes_and_aliases(tmp_path):
    db = lsmdb.open(str(tmp_path), options=_options())
    try:
        # Keyword style.
        db.register_overrides(
            {b"k1": b"v1"}, start_round=1, end_round=3
        )
        # Positional (entries, start, end).
        db.register_overrides([(b"k2", b"v2")], 2, 4)
        # Positional (start, end, entries).
        db.register_override(3, 5, {b"k3": b"v3"})
        # Short keyword aliases.
        db.add_overrides({b"k4": b"v4"}, start=4, end=6)

        db.advance_to_round(3)
        assert db.get(b"k1") is None       # [1, 3) expires at round 3
        assert db.get(b"k2") == b"v2"      # [2, 4)
        assert db.get(b"k3") == b"v3"      # [3, 5) starts at round 3
        assert db.get(b"k4") is None       # [4, 6) has not started

        db.advance_to_round(4)
        assert db.get(b"k2") is None       # [2, 4) expires at round 4
        assert db.get(b"k3") == b"v3"
        assert db.get(b"k4") == b"v4"      # [4, 6) starts at round 4

        tx = db.snapshot()
        assert tx.current_round() == 4
        assert tx.get(b"k3") == b"v3"
        assert tx.get(b"k4") == b"v4"
        tx.close()

        db.set_round(6)
        assert db.get(b"k3") is None
        assert db.get(b"k4") is None
    finally:
        db.close()


def test_reopen_recovers_round_overlays_and_torn_metadata_tail(tmp_path):
    path = str(tmp_path)
    opt = _options(sync=True)
    db = lsmdb.open(path, options=opt)
    try:
        db.put(b"k", b"formal-before")
        db.register_overrides({b"k": b"trial", b"rk": b"r"}, 2, 8)
        db.advance_round(2)
        db.put(b"k", b"formal-after")
        db.advance_round(3)
    finally:
        db.close()

    db = lsmdb.open(path, options=opt)
    try:
        assert db.current_round() == 3
        assert db.get(b"k") == b"trial"
        assert db.get(b"rk") == b"r"
        db.advance_round(8)
        assert db.get(b"k") == b"formal-after"
    finally:
        db.close()

    # Simulate a short/torn append to the round metadata WAL.
    round_log = os.path.join(path, "round.log")
    with open(round_log, "ab") as f:
        f.write(b"\x01\x02\x03\x04")
        f.write((1000).to_bytes(4, "little"))
        f.write(b"partial metadata payload")

    db = lsmdb.open(path, options=opt)
    try:
        assert db.current_round() == 8
        assert db.get(b"k") == b"formal-after"
        db.put(b"after-torn", b"ok")
    finally:
        db.close()

    db = lsmdb.open(path, options=opt)
    try:
        assert db.get(b"after-torn") == b"ok"
        assert db.current_round() == 8
    finally:
        db.close()


def test_compaction_progress_does_not_block_round_write_or_old_tx(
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
            errors.append("compaction merge barrier timed out")
        return orig_execute(*args, **kwargs)

    monkeypatch.setattr(compaction, "execute_merge", slow_execute)

    db = lsmdb.open(path, options=_options())
    compact_thread = None
    try:
        for batch in range(5):
            for i in range(100):
                db.put(b"k%06d" % (batch * 100 + i), b"v" * 20)
            db.flush()
        db.put(b"cfg", b"formal-old")
        db.flush()
        db.register_overrides({b"cfg": b"trial"}, 1, 10)

        old_tx = db.read_transaction()

        def run_compact():
            try:
                db.compact()
            except BaseException:  # noqa: BLE001
                errors.append("compaction thread raised")
                raise

        compact_thread = threading.Thread(target=run_compact)
        compact_thread.start()
        assert started.wait(5), "compaction did not enter execute_merge"

        t0 = time.monotonic()
        assert db.advance_round(1) == 1
        assert time.monotonic() - t0 < 10

        t0 = time.monotonic()
        db.put(b"cfg", b"formal-during-compaction")
        db.put(b"later-key", b"later-value")
        assert time.monotonic() - t0 < 10

        new_tx = db.read_transaction()
        assert old_tx.get(b"cfg") == b"formal-old"
        assert old_tx.get(b"later-key") is None
        assert new_tx.get(b"cfg") == b"trial"
        assert new_tx.get(b"later-key") == b"later-value"
        assert sum(1 for _ in old_tx.scan()) >= 501
        assert sum(1 for _ in new_tx.scan()) >= 502

        release.set()
        compact_thread.join(20)
        assert not compact_thread.is_alive()
        assert not errors, errors

        # Pinned old readers survive retirement and compaction completion.
        assert old_tx.get(b"cfg") == b"formal-old"
        assert new_tx.get(b"cfg") == b"trial"
        assert db.get(b"cfg") == b"trial"
        old_tx.close()
        new_tx.close()
    finally:
        release.set()
        if compact_thread is not None:
            compact_thread.join(5)
        db.close()


def test_existing_database_without_round_log_keeps_plain_semantics(tmp_path):
    path = str(tmp_path / "existing")
    db = lsmdb.open(path, options=_options(sync=True))
    db.put(b"old", b"value")
    db.close()

    assert not os.path.exists(os.path.join(path, "round.log"))
    db = lsmdb.open(path, options=_options(sync=True))
    try:
        assert db.current_round() == 0
        assert db.get(b"old") == b"value"
        assert list(db.scan()) == [(b"old", b"value")]
        db.put(b"new", b"v2")
        assert db.get(b"new") == b"v2"
    finally:
        db.close()
