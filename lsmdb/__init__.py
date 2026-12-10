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
    InvalidRoundError,
    InvalidSubscriptionError,
    LSMDBError,
    OverlayError,
    RoundError,
    SubscriptionError,
    SubscriptionExistsError,
    SubscriptionNotFoundError,
    SubscriptionPositionError,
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
    "__version__",
]
