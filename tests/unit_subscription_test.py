"""Tests for persistent key-range change subscriptions."""

import os
import random
import stat
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import lsmdb
from lsmdb import (
    ChangeRecord,
    InvalidSubscriptionError,
    SubscriptionNotFoundError,
    SubscriptionPositionError,
)


def _u64(value):
    return int(value).to_bytes(8, "big")


def _random_bytes(rng, size):
    # Compatible with Python 3.8 (Random.randbytes arrived in 3.9).
    return bytes(rng.getrandbits(8) for _ in range(size))


def _open(tmp_path, **options):
    opts = lsmdb.Options(sync=False, **options)
    return lsmdb.open(str(tmp_path / "db"), options=opts)


def test_delivery_order_record_shape_and_identical_repeats(tmp_path):
    db = _open(tmp_path)
    try:
        sub = db.subscribe("main", b"a", b"z")

        db.put(b"k1", b"v1")
        db.put(b"k1", b"v1")  # identical value is still a separate event
        db.put(b"k2", b"v2")
        db.delete(b"k2")
        db.put(b"zzz", b"excluded")  # >= b"z"

        first = sub.fetch(1)
        assert len(first) == 1
        r1 = first[0]
        assert isinstance(r1, ChangeRecord)
        assert int(r1.position) == 1
        assert r1.position.subscription == "main"
        assert r1.key == b"k1" and r1.value == b"v1"
        assert r1.op == 0 and r1.kind == "put" and r1.is_put
        assert tuple(r1) == (1, 0, b"k1", b"v1")
        assert r1["key"] == b"k1" and r1["position"] == 1
        assert r1.get("missing") is None

        second = sub.fetch(1)
        assert [int(r.position) for r in second] == [2]
        assert second[0].value == b"v1"

        batch = sub.fetch(2)
        assert [int(r.position) for r in batch] == [3, 4]
        put_record, delete_record = batch
        assert put_record.key == b"k2" and put_record.value == b"v2"
        assert delete_record.key == b"k2" and delete_record.value == b""
        assert delete_record.op == 1 and delete_record.kind == "delete"
        assert delete_record.is_delete

        assert sub.fetch(10) == []
        assert sub.ack_position == 0
    finally:
        db.close()


def test_batch_limit_validation_and_empty_batches(tmp_path):
    db = _open(tmp_path)
    try:
        sub = db.subscribe("s", None, None)
        assert sub.fetch(3) == []
        for bad in (0, -1, 1.0, "3", True):
            with pytest.raises((TypeError, InvalidSubscriptionError)):
                sub.fetch(bad)
        with pytest.raises(TypeError):
            db.fetch_subscription("s", 1.0)
    finally:
        db.close()


def test_ack_validation_idempotence_and_reopen(tmp_path):
    db = _open(tmp_path)
    path = db.path
    sub = db.subscribe("s", b"k", b"k\xff")
    for i in range(4):
        db.put(b"k", b"v%d" % i)

    first = sub.fetch(2)
    second = sub.fetch(2)
    assert [int(r.position) for r in first] == [1, 2]
    assert [int(r.position) for r in second] == [3, 4]

    with pytest.raises(SubscriptionPositionError):
        sub.ack(5)
    with pytest.raises(SubscriptionPositionError):
        sub.ack(99)
    with pytest.raises(SubscriptionNotFoundError):
        db.ack_subscription("missing", 1)

    assert sub.ack(second[-1].position) == 4
    assert sub.ack(1) == 1          # earlier confirmed prefix is idempotent
    assert sub.ack(4) == 4         # same position retried
    assert sub.ack(second[-1].position) == 4
    assert sub.ack_position == 4

    db.close()

    db2 = lsmdb.open(path)
    try:
        reopened = db2.subscription("s")
        assert reopened.ack_position == 4
        assert reopened.ack(4) == 4
        assert reopened.fetch(10) == []

        db2.put(b"k", b"after-reopen")
        batch = reopened.fetch(10)
        assert len(batch) == 1
        assert int(batch[0].position) == 5
        assert batch[0].value == b"after-reopen"
        reopened.ack(batch[0].position)
    finally:
        db2.close()

    db3 = lsmdb.open(path)
    try:
        assert db3.subscription("s").fetch(10) == []
        assert db3.get(b"k") == b"after-reopen"
    finally:
        db3.close()


def test_overlapping_subscriptions_have_independent_cursors_and_positions(tmp_path):
    db = _open(tmp_path)
    try:
        low = db.subscribe("low", b"a", b"z")
        broad = db.subscribe("broad", None, None)
        db.put(b"k", b"shared")

        low_record = low.fetch(1)[0]
        broad_record = broad.fetch(1)[0]
        assert int(low_record.position) == 1
        assert int(broad_record.position) == 1
        assert low_record.position.subscription == "low"
        assert broad_record.position.subscription == "broad"

        with pytest.raises(SubscriptionPositionError):
            low.ack(broad_record.position)
        with pytest.raises(SubscriptionPositionError):
            db.ack_subscription("low", broad_record.position)

        low.ack(low_record.position)
        broad.ack(broad_record.position)
        assert low.ack_position == 1
        assert broad.ack_position == 1

        with pytest.raises(lsmdb.SubscriptionExistsError):
            db.subscribe("low", b"a", b"z")
    finally:
        db.close()


def test_half_open_byte_order_interval_and_creation_start(tmp_path):
    db = _open(tmp_path)
    try:
        sub = db.subscribe("range", b"a", b"c")
        db.put(b"a", b"a-value")
        db.put(b"b", b"b-value")
        db.put(b"c", b"c-value")
        db.put(b"\xff", b"high")
        assert [r.key for r in sub.fetch(10)] == [b"a", b"b"]

        # A subscription created after a write does not replay history.
        later = db.subscribe("later", b"a", b"\xff")
        assert later.fetch(10) == []
        db.put(b"d", b"new")
        assert [r.key for r in later.fetch(10)] == [b"d"]

        for lo, hi in ((b"c", b"a"), (b"a", b"a")):
            with pytest.raises(InvalidSubscriptionError):
                db.subscribe("bad-%r-%r" % (lo, hi), lo, hi)
    finally:
        db.close()


def test_unacked_delivered_position_survives_reopen_for_ack(tmp_path):
    db = _open(tmp_path)
    path = db.path
    sub = db.subscribe("durable-delivery", None, None)
    db.put(b"k", b"v")
    record = sub.fetch(1)[0]
    position = record.position
    assert sub.ack_position == 0
    db.close()

    db2 = lsmdb.open(path)
    try:
        reopened = db2.subscription("durable-delivery")
        # The position was delivered before close and remains confirmable.
        assert reopened.ack(position) == 1
        assert reopened.ack_position == 1
    finally:
        db2.close()


def test_acked_broad_queue_is_released_while_lagging_low_queue_survives(tmp_path):
    path = str(tmp_path / "db")
    db = lsmdb.open(
        path,
        options=lsmdb.Options(
            sync=False,
            memtable_max_bytes=1 << 20,
            block_size=4 << 10,
            target_file_size=8 << 20,
        ),
    )
    try:
        low = db.subscribe("low", _u64(0), _u64(32))
        broad = db.subscribe("broad", _u64(0), _u64(128))
        rng = random.Random(1234)

        expected_low = []
        broad_count = 0
        for high_index in range(512):
            key = _u64(64 + high_index % 32)
            value = _random_bytes(rng, 8192)
            db.put(key, value)
            broad_count += 1
            if (high_index + 1) % 4 == 0:
                low_index = (high_index + 1) // 4 - 1
                key = _u64(low_index % 32)
                value = _random_bytes(rng, 4096)
                db.put(key, value)
                expected_low.append((key, value))
                broad_count += 1

        assert len(expected_low) == 128
        assert broad_count == 640

        consumed = 0
        while True:
            batch = broad.fetch(128)
            if not batch:
                break
            for record in batch:
                assert record.is_put
                consumed += 1
            broad.ack(batch[-1].position)
        assert consumed == broad_count
        assert broad.ack_position == broad_count

        db.flush()
        db.compact()
    finally:
        db.close()

    total = 0
    seen = set()
    for dirpath, _dirs, filenames in os.walk(path):
        for name in filenames:
            st = os.lstat(os.path.join(dirpath, name))
            if not stat.S_ISREG(st.st_mode):
                continue
            inode = (st.st_dev, st.st_ino)
            if inode in seen:
                continue
            seen.add(inode)
            total += st.st_size

    # The lagging low queue is about 512 KiB; compacted latest values are
    # under ~0.5 MiB.  The fully acknowledged broad queue must not retain its
    # ~4.5 MiB of event values.
    assert total < 3 * 1024 * 1024, total

    db2 = lsmdb.open(path)
    try:
        low2 = db2.subscription("low")
        records = []
        while True:
            batch = low2.fetch(64)
            if not batch:
                break
            records.extend(batch)
        assert len(records) == len(expected_low)
        for i, record in enumerate(records):
            key, value = expected_low[i]
            assert int(record.position) == i + 1
            assert record.key == key
            assert record.value == value

        broad2 = db2.subscription("broad")
        assert broad2.ack_position == broad_count
        assert broad2.fetch(10) == []

        db2.put(_u64(100), b"after-reopen")  # outside broad [0,128)? 100 inside
        new_batch = broad2.fetch(10)
        assert len(new_batch) == 1
        assert int(new_batch[0].position) == broad_count + 1
        assert new_batch[0].key == _u64(100)
    finally:
        db2.close()
