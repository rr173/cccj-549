"""lsmdb — a from-scratch LSM-tree key/value storage engine in pure Python.

Durable (WAL + fsync), crash-safe (atomic manifest commit), immutable
SSTables with bloom filters and sparse indexes, size-tiered/leveled/hybrid
compaction, and a streaming merge scan.

In addition to the ordinary formal key/value API, the database supports
explicit sampling rounds and round-scoped temporary binary overrides with
fixed-round read transactions::

    import lsmdb

    db = lsmdb.open("/tmp/mydb")
    db.put(b"config", b"formal")
    db.register_overrides({b"config": b"trial"}, start_round=1, end_round=4)
    db.advance_round(1)
    assert db.get(b"config") == b"trial"

    tx = db.read_transaction()       # fixed at round 1 and committed data
    db.advance_round(2)
    assert tx.get(b"config") == b"trial"

    db.advance_round(4)              # end_round=4 means [1, 4)
    assert db.get(b"config") == b"formal"
    db.close()

Persistent key-range change subscriptions provide ordered, individually
acknowledgeable formal write/delete records::

    sub = db.subscribe("inspector-1", b"dev-00", b"dev-32")
    db.put(b"dev-00", b"value")
    batch = sub.fetch(100)          # [] when no unpaged records
    sub.ack(batch[-1].position)
    db.close()
    db = lsmdb.open("/tmp/mydb")
    sub = db.subscription("inspector-1")
    assert sub.fetch(100) == []      # acknowledged prefix stays confirmed

Named restore points fix the formal data durably and can be reopened by name
after compaction, close and reopen.  A rollback preview diffs one point against
the current formal data over a half-open key interval and confirms atomically,
reverting only that interval::

    db.put(b"dev-05", b"good")
    db.create_restore_point("before-edit")
    db.put(b"dev-05", b"bad")

    preview = db.preview_rollback("before-edit", b"dev-00", b"dev-32")
    preview.changes[0].kind          # "replace"
    preview.confirm()                # atomic; a concurrent in-interval write
                                     # raises RollbackConflictError instead
    assert db.get(b"dev-05") == b"good"

Formal values can also carry an absolute expiration instant (a device lease).
Nothing is removed on a timer; an explicit sweep at a caller-supplied instant
deletes the due values as ordinary formal deletes, and a renewal that lands
after the sweep selected an old lease is never deleted::

    db.put_expiring(b"dev-09", b"registration", expire_at=1000)
    db.renew(b"dev-09", b"renewed", expire_at=5000)
    db.expire_due(2000)              # -> []  (the renewed lease survives)
    db.get_expiry(b"dev-09")         # -> 5000
    db.expire_due(5000)              # -> [b"dev-09"]; emits a formal delete

Quick start::

    import lsmdb
    db = lsmdb.open("/tmp/mydb")
    db.put(b"user:1", b"alice")     # durable on return (sync=True by default)
    assert db.get(b"user:1") == b"alice"
    db.delete(b"user:1")            # tombstone
    assert db.get(b"user:1") is None
    db.close()
"""

from .db import DB, Options, ReadTransaction, open
from .errors import (
    ClosedError,
    CorruptionError,
    DatabaseLockedError,
    InvalidRestorePointError,
    InvalidRollbackError,
    InvalidRoundError,
    InvalidSubscriptionError,
    LSMDBError,
    OverlayError,
    RestorePointError,
    RestorePointExistsError,
    RestorePointNotFoundError,
    RollbackConflictError,
    RollbackError,
    RollbackPreviewError,
    RoundError,
    SubscriptionError,
    SubscriptionExistsError,
    SubscriptionNotFoundError,
    SubscriptionPositionError,
)
from .restore import (
    RestorePoint,
    RestorePointStore,
    RollbackChange,
    RollbackPreview,
    RollbackResult,
    compute_changes,
)
from .subscriptions import (
    ChangeRecord,
    Subscription,
    SubscriptionPosition,
    SubscriptionManager,
)

__version__ = "0.1.0"
__author__ = "Vansh Singh"

__all__ = [
    "DB",
    "Options",
    "ReadTransaction",
    "open",
    "LSMDBError",
    "CorruptionError",
    "DatabaseLockedError",
    "ClosedError",
    "RoundError",
    "InvalidRoundError",
    "OverlayError",
    "Subscription",
    "ChangeRecord",
    "SubscriptionPosition",
    "SubscriptionManager",
    "SubscriptionError",
    "InvalidSubscriptionError",
    "SubscriptionExistsError",
    "SubscriptionNotFoundError",
    "SubscriptionPositionError",
    "RestorePoint",
    "RestorePointStore",
    "RestorePointError",
    "InvalidRestorePointError",
    "RestorePointExistsError",
    "RestorePointNotFoundError",
    "RollbackChange",
    "RollbackPreview",
    "RollbackResult",
    "compute_changes",
    "RollbackError",
    "RollbackConflictError",
    "RollbackPreviewError",
    "InvalidRollbackError",
    "__version__",
]
