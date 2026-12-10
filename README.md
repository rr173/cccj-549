# lsmdb

A from-scratch **LSM-tree key/value storage engine** written in pure Python.

The goal is a small, readable, *actually durable* engine that survives crashes
and provably behaves like a key/value map. It is verified against an in-memory
`dict` oracle across a large randomized op battery and against `SIGKILL`-based
power-loss simulation. Keys and values are arbitrary `bytes`.

- **Zero required dependencies** — runs on the Python 3.8+ standard library
  alone. (`sortedcontainers` is auto-detected for a faster memtable; a built-in
  skip list is the zero-dep fallback.)
- **Durable** — every acknowledged write hits a write-ahead log and is
  `fsync`'d (with `F_FULLFSYNC` on macOS) before the call returns.
- **Crash-safe** — the set of live SSTables is committed through an atomically
  replaced manifest; a crash mid-flush or mid-compaction never corrupts state.
- **Real LSM** — immutable SSTables with per-file bloom filters and sparse
  block indexes, a sequence-number recency model, and size-tiered / leveled /
  hybrid compaction with a streaming k-way merge.

```python
import lsmdb

db = lsmdb.open("/path/to/db")
db.put(b"user:1", b"alice")     # durable on return (sync=True by default)
assert db.get(b"user:1") == b"alice"
db.delete(b"user:1")            # tombstone
assert db.get(b"user:1") is None

for k, v in db.scan(b"user:", b"user;"):   # sorted, deduped, tombstone-free
    print(k, v)

db.close()
```

---

## Why an LSM tree?

An LSM (Log-Structured Merge) tree turns random writes into sequential writes.
Writes land in an in-memory sorted buffer (the *memtable*) and an append-only
log (the *WAL*). When the memtable fills, it is flushed as a sorted, immutable
file (an *SSTable*). Reads consult the memtable first, then the SSTables newest
to oldest. A background *compaction* process merges SSTables to reclaim space
from overwritten/deleted keys and to keep read amplification bounded. This is
the design behind LevelDB, RocksDB, Cassandra, and many others.

## Architecture

```
            put/delete                         get / scan
                |                                   |
                v                                   v
        +---------------+                  newest ----------> oldest
        |  WAL (fsync)  |                  memtable
        +-------+-------+                     |
                |                          L0 SSTables   (may overlap)
                v                             |
         active MemTable  --flush-->       L1 SSTables   (non-overlapping)
         (sorted buffer)                      |
                                           L2 ...        (10x larger each)
                                              ^
                                         compaction
                                    (k-way merge, drop dead
                                     versions + tombstones)

   MANIFEST  = the single atomic commit point describing the live file set.
```

### On-disk formats

All integers little-endian; CRC32 per WAL frame for corruption detection.

**Logical record** (the shared unit used by the WAL, memtable encode, and
SSTable — one serialization path, so there is no chance of two encoders
disagreeing).  Two self-describing wire versions share their leading bytes:

```
v1: op:1  seqno:8  klen:4  vlen:4  key:klen  value:vlen
v2: op:1  seqno:8  klen:4  vlen:4  expire_at:8  key:klen  value:vlen
```

`op` is `0`=PUT or `1`=DELETE for v1; v2 uses wire marker `2` for a PUT that
carries the absolute `expire_at`, which the decoder normalizes back to an
ordinary PUT with a separate expiration field.  Old v1 records are untouched,
so databases written by earlier versions open without migration.

**WAL frame** (`wal_*.log`, append-only):

```
crc32:4  rlen:4  record:rlen
```

On recovery the WAL is read until EOF or the first bad/short/CRC-mismatch frame,
then truncated there. A torn tail-write is the *expected* result of a crash and
is not an error.

**SSTable** (`sst_*.sst`, sorted + immutable):

```
[ data block 0 ][ data block 1 ]...[ bloom filter ][ sparse index ][ footer:40 ]
```

The 40-byte fixed footer (read by seeking `filesize - 40`) points at the bloom
filter and the sparse index. The sparse index keeps one `(first_key, offset,
length)` entry per ~4 KiB block; a `get` binary-searches the index, bloom-checks
the file, then linear-scans a single block.

**MANIFEST** (the catalog of live state) is written atomically:
`write MANIFEST.tmp → fsync → os.replace → fsync dir`. It records the level
layout, the next sequence number, the next file id, and a **log number** (the
LevelDB mechanism that makes "manifest committed, old WAL not yet deleted" safe
on recovery). A `MANIFEST.bak` is kept for forensic recovery.

### Recency model

A monotonically increasing **sequence number** is stamped on every record and
persisted in the manifest. When the same key exists in multiple places, the
highest seqno wins — that is the single source of truth for "newest", never file
mtime or level. The k-way merge orders by `(key, -seqno)` and emits exactly one
record (the newest) per key.

## Crash safety, precisely

- **A write is durable iff it was acknowledged.** `put`/`delete` append to the
  WAL and `fsync` (default `sync=True`) before returning. After `SIGKILL`,
  replaying the WAL reconstructs the exact pre-crash memtable.
- **The manifest is the only commit point.** Compaction writes brand-new files,
  then atomically swaps the manifest, then deletes obsolete inputs. A crash
  before the swap leaves orphan files (garbage-collected on next open); a crash
  after the swap but before the deletes leaves harmless orphans (also GC'd).
  There is no window in which the live set is inconsistent.
- **Log number.** When a memtable is flushed, the manifest records that all
  earlier WAL segments are obsolete *before* deleting them. If the process dies
  between the manifest save and the WAL delete, recovery **skips** the stale WAL
  instead of replaying its old, low-seqno records over the newer SSTables.

The crash test models this exactly: a child process applies a deterministic op
sequence with `sync=True`, recording each acknowledged op, and is `SIGKILL`'d at
a random point. The parent reopens and asserts the recovered state equals the
oracle after applying ops `[0, k)` for some `k ≥ acked` — i.e. every
acknowledged op survives, and the recovered state is a valid prefix of history
(no invented, dropped-from-the-middle, or reordered data).

## Public API

```python
db = lsmdb.open(path, options=lsmdb.Options(
        memtable_max_bytes = 4 << 20,   # flush threshold
        block_size         = 4 << 10,   # SSTable data block target
        l0_compaction_trigger = 4,      # L0 files before size-tiered compaction
        fanout             = 10,        # level size multiplier
        base_level_bytes   = 32 << 20,
        target_file_size   = 8 << 20,
        bloom_fp_rate      = 0.01,
        sync               = True,      # fsync WAL on every write
        compaction         = "hybrid",  # "leveled" | "size_tiered" | "hybrid"
        memtable_impl      = "auto",    # "auto" | "skiplist" | "sorteddict"
))

db.put(key, value)        # bytes -> bytes, durable on return
db.get(key, default=None) # -> value | default
db.delete(key)            # tombstone
db.scan(lo, hi)           # yields (key, value), sorted, [lo, hi), streaming
db.items() / db.keys()    # full iteration

# Formal values can carry an absolute expiration instant (device leases).
db.put_expiring(key, value, expire_at=1_700_000_000)  # or db.put(..., expire_at=...)
db.renew(key, new_value, expire_at=1_700_003_600)     # replace value + expiry
db.touch_expiry(key, expire_at)                       # keep value, replace expiry
db.get_expiry(key)                                     # -> int | None
db.expire_due(now)                                     # sweep values with expire_at <= now

db[key]; db[key] = v; del db[key]; key in db   # Mapping sugar
db.flush()                # force memtable -> SSTable (test/ops hook)
db.compact()              # force full compaction
db.stats()                # level sizes, file counts, memtable usage
db.close()                # flush + fsync + release directory lock

with lsmdb.open(path) as db:   # context manager
    ...
```

### Expiring formal values and lease cleanup

Device registrations can be leased for a fixed term.  A formal `put` can carry
an **absolute expiration instant** (`expire_at`, a non-negative integer whose
units and epoch are defined by the caller — the engine has no clock of its
own).  The value is stored through the normal durable WAL/SSTable path; nothing
is removed automatically.  An explicit sweep at a caller-supplied instant
deletes exactly the values whose expiration has been reached, and each removal
is an ordinary formal delete.

```python
import lsmdb

db = lsmdb.open("/tmp/devices-db")
sub = db.subscribe("inspector", b"device:", b"device;")

# Write a registration that expires at an absolute instant.
db.put_expiring(b"device:alpha", b"registration-a", expire_at=1000)
db.put(b"device:beta", b"registration-b", expire_at=2000)   # kwarg form
db.put(b"device:gamma", b"permanent")                       # no expiration

db.get_expiry(b"device:alpha")        # -> 1000
db.get_expiry(b"device:gamma")        # -> None (ordinary value)

# Cleanup uses the caller's clock and only touches expire_at <= now.
db.expire_due(999)                    # -> []           (nothing due yet)
db.expire_due(1000)                   # -> [b"device:alpha"]
db.get(b"device:alpha")               # -> None         (gone from point reads)
dict(db.scan(b"device:", b"device;")) # alpha is absent from scans too

# Renewing a lease replaces both the value and its expiration.
db.renew(b"device:beta", b"registration-b2", expire_at=5000)
db.expire_due(2000)                   # -> []  (the old expiry cannot delete the renewal)

# A plain write removes the expiration; an ordinary delete is unchanged.
db.put(b"device:gamma", b"still-permanent")
db.get_expiry(b"device:gamma")        # -> None
```

Semantics:

- **Explicit, caller-driven cleanup.** Passing time changes nothing on its own;
  `expire_due(now)` (aliases include `purge_expired`, `sweep_expired`,
  `cleanup_expired`, `reap`) performs the work and only processes records with
  `expire_at <= now`.  An optional `lo`/`hi` restricts the sweep to a half-open
  byte interval.  The call returns the keys it actually removed and is safe to
  repeat.
- **Expiration is metadata on a formal PUT.** It is stored in the record itself
  (a self-describing wire extension that leaves every old-format record byte
  for byte compatible), survives flush and compaction, and is visible via
  `get_expiry`.  A later ordinary `put` (no `expire_at`) overwrites the value
  *and clears the expiration*, so it never expires; a `delete` behaves exactly
  as before.
- **Renewal vs. sweep safety.** The sweep snapshots its candidate keys without
  blocking writes, then re-validates each key under the catalog lock immediately
  before deleting.  If a lease was renewed (or plainly overwritten, or deleted)
  after the candidate scan, the current record no longer matches and is kept: an
  old lease term can never delete a renewed value nor emit a deletion event for
  it.  Values with no later renewal are cleaned normally.
- **Subscriptions observe a formal delete.** Each swept value produces exactly
  one ordinary `delete` event in every matching range subscription, with the
  same ordering, durability and crash-reconciliation guarantees as a manual
  delete.  Expiring `put` events carry their `expire_at` on the delivered
  record (`record.expire_at`).
- **Crash consistency.** Sweep deletes go through the standard WAL frame, so a
  process killed mid-sweep leaves a valid *prefix* of the cleanup applied: every
  acknowledged delete is present in both the LSM data and the subscription
  queue — the two can never disagree — and reopening plus another
  `expire_due(now)` finishes the remainder.  Confirmed deletes never resurrect.
- Existing databases open unchanged, and all previous APIs keep working.

### Sampling rounds and temporary overrides

The collection/calibration workflow can try a batch of binary parameter values
for a few sampling rounds without changing the formal key/value state.

```python
db = lsmdb.open(path)
db.put(b"calibration", b"formal-value")

# One atomic batch: at least one key; keys inside the batch must be unique.
# The interval is half-open: [start_round, end_round).
batch_id = db.register_overrides(
    {b"calibration": b"trial-value", b"other": b"trial-other"},
    start_round=2,
    end_round=6,
)

assert db.current_round() == 0       # rounds start at zero; no clock is used
db.advance_round(2)                  # skip/repeat are allowed; backwards raises
assert db.get(b"calibration") == b"trial-value"

# Formal writes and deletes still modify the ordinary LSM data.  While an
# override is active, point reads and byte-order scans prefer the override.
db.put(b"calibration", b"background-formal-update")
assert db.get(b"calibration") == b"trial-value"

db.advance_round(6)                  # the batch expires at end_round
assert db.get(b"calibration") == b"background-formal-update"
```

Priority when several active batches contain the same key:

1. the batch with the larger `start_round` wins;
2. for equal `start_round`, the later registered batch wins.

Registration requires `start_round > current_round` and `end_round > start_round`.
The alternative calling conventions `register_overrides(entries, start, end)`,
`register_overrides(start, end, entries)`, and keyword names `start=`/`end=`
are accepted, along with aliases such as `register_override`,
`register_round_overrides`, and `advance_to_round`.

A read-only transaction fixes both the round and the committed formal/overlay
state at creation.  Copying the active memtable and pinning immutable SSTable
readers means the first `get`/`scan` may happen much later without seeing
subsequent writes, round advances, or compaction retirement:

```python
tx = db.read_transaction()          # aliases: begin_read(), snapshot()
assert tx.round == 2
db.advance_round(10)
db.put(b"new", b"later")
assert tx.get(b"calibration") == b"trial-value"
assert list(tx.scan(b"", b"\xff")) == ...
tx.close()                          # or: with db.read_transaction() as tx: ...
```

These transactions are process-local.  Round advances and batch registrations
are appended as CRC-framed records to `round.log` and fsync'ed before
acknowledgement; a torn tail is truncated on reopen, so recovery keeps complete
prior operations and ignores partial writes.  The log is created lazily, so a
database that never uses rounds has no additional metadata file.

Compaction runs its expensive merge outside the short catalog lock.  A blocked
or long compaction therefore does not prevent `advance_round()` or a synchronous
`put()` from returning; open read transactions pin their SSTable readers and
compaction still commits and finishes.

A directory lock (`flock` on `lsmdb.LOCK`) prevents two processes opening the
same database at once.

### Persistent key-range change subscriptions

An inspection worker often needs every formal write/delete in its assigned
key segment, including repeated writes of the same value.  Point reads and
scans only expose the newest value after compaction, so lsmdb maintains
independent, durable per-subscription event queues.

```python
import lsmdb

db = lsmdb.open("/tmp/inspection-db")

# Half-open raw-byte interval [lo, hi).  None means unbounded on that side.
low = db.subscribe(
    "inspector-low",
    lo=(0).to_bytes(8, "big"),
    hi=(32).to_bytes(8, "big"),
)
broad = db.subscribe("inspector-broad", lo=None, hi=None)

db.put((0).to_bytes(8, "big"), b"device-value")
db.delete((1).to_bytes(8, "big"))

# Fetch at most batch_size records.  An empty list means the current paging
# cursor has no more records right now; this call never blocks.
batch = low.fetch(64)
for record in batch:
    record.position      # subscription-local, acknowledgeable integer token
    record.seqno        # engine-wide commit sequence
    record.kind         # "put" or "delete"
    record.op           # 0 for PUT, 1 for DELETE (also compares to strings)
    record.key
    record.value        # b"" for deletes

# Fetching pages through the delivery cursor but does not advance the
# confirmation cursor.  Confirm the last delivered position after the batch
# has been durably processed by the inspector.
low.ack(batch[-1].position)

# The same operations are available through the database object and many
# common aliases:
db.fetch_subscription("inspector-low", 64)
db.ack_subscription("inspector-low", batch[-1].position)
db.subscription("inspector-low")          # reopen a handle in this process
db.close()

# Names, intervals, delivery watermarks and acknowledgement progress are
# persisted.  After reopening, collect from the same name and replay a lost
# acknowledgement with the original position.
db = lsmdb.open("/tmp/inspection-db")
low = db.subscription("inspector-low")
assert low.ack_position == 1
low.ack(batch[-1].position)               # idempotent for same/earlier prefix
```

Semantics:

- A subscription receives only ordinary formal `put`/`delete` commits that
  occur **after** successful creation and whose keys satisfy the half-open
  byte-order interval.  Round overrides never appear in a subscription.
- Every matching change is delivered once in engine commit order.  Repeated
  writes of the identical value are separate records.
- Each subscription has its own position namespace and cursors.  Overlapping
  intervals are independent; a position token owned by another subscription
  is rejected.  Acknowledging a position beyond the delivered high-water mark
  is rejected.
- `fetch(limit)` advances the process-local batch/delivery cursor and records
  the durable delivered high-water mark used to validate confirmations; it does
  **not** advance `ack_position`.  A restart resets the paging cursor to the
  durable acknowledgement prefix, so unacknowledged records are redelivered.
- `ack(position)` is a durable prefix confirmation.  Re-acknowledging the same
  or an earlier confirmed position is a successful no-op/high-water replay.
  Confirmation atomically updates `state.json`; whole event segments covered
  by the acknowledgement are deleted, so a stopped/lagging subscription retains
  only its own unconfirmed segment data while fully acknowledged overlapping
  subscriptions release their disk space.
- Subscription event frames are CRC-protected.  Synchronous formal writes first
  fsync the main WAL; subscription segments are fsync'ed at segment rotation
  and database flush/recovery barriers.  If a process exits between the formal
  WAL commit and a private queue append, WAL replay reconciles the missing
  events; torn tails are truncated and never become subscription records.
- Subscription files live under `subscriptions/<name-hash>/`.  Compaction only
  manages LSM SSTables and therefore does not remove subscription history;
  acknowledgement-driven segment reclamation is what releases consumed feed
  data.

Common API aliases include `create_subscription`, `register_subscription`,
`watch`, `fetch/poll/receive/collect_records`, and `confirm/acknowledge`.

### Named restore points and key-range rollback

A restore point is a fixed, self-contained copy of the formal key/value data at
the moment it was created.  Unlike a read transaction it is durable: it
survives compaction, `close()` and reopening the database, and can be reopened
by name and point-read or scanned.  Values never change, and reusing a name is
rejected rather than overwriting the existing point.

```python
db = lsmdb.open("/tmp/config-db")

for i in range(32):
    db.put(b"dev-%02d" % i, b"good-%02d" % i)
point = db.create_restore_point("before-bulk-edit")

# A mistaken batch edit damages an interval.
for i in range(4, 20):
    db.put(b"dev-%02d" % i, b"bad-%02d" % i)
db.put(b"dev-99", b"unrelated-new")

db.close()
db = lsmdb.open("/tmp/config-db")          # point survives reopen
point = db.restore_point("before-bulk-edit")
assert point.get(b"dev-05") == b"good-05"
assert dict(point.scan(b"dev-00", b"dev-32")) == {
    b"dev-%02d" % i: b"good-%02d" % i for i in range(32)
}

# Preview a rollback over a half-open raw-byte interval.
preview = db.preview_rollback("before-bulk-edit", b"dev-04", b"dev-64")
for change in preview.changes:              # sorted by key
    change.key, change.kind                 # kind: "add" | "replace" | "delete"
    change.before, change.after             # None when that side is absent
    change.before_present, change.after_present

preview.confirm()                           # atomic; interval only
assert db.get(b"dev-05") == b"good-05"
assert db.get(b"dev-99") == b"unrelated-new"   # outside interval untouched
```

Semantics:

- A restore point captures **formal** data only (ordinary `put`/`delete`).
  Round overrides are never included.  Creating a point takes a consistent
  snapshot while ordinary writes and compaction continue; the snapshot lives in
  its own immutable SSTables under `restore_points/`.
- A preview lists only keys that genuinely differ: keys to add (present at the
  point, absent now), replace (different values) or delete (absent at the point,
  present now).  Equal values produce no entry.  It is computed from one fixed
  formal view captured at preview time; reads and compaction proceed meanwhile.
- A confirmation applies the whole interval to the restore point's formal data
  and leaves keys outside the interval untouched.  It is written as **one
  atomic WAL frame**, so a crash mid-write applies all of it or none of it.
  Subscription queues observe the rollback records in commit order; keys whose
  value was already correct generate no change.
- A preview is only confirmable in the database open that produced it.  If any
  successful formal write/delete touches a key in the interval after the
  preview's view was captured, confirmation raises
  `RollbackConflictError` without changing data or subscription progress — even
  if the key was later set back to its previewed value, inserted-then-deleted,
  or compacted away.  Writes outside the interval, compaction, and round changes
  never cause a conflict; take a new preview and confirm again.

APIs/aliases include `savepoint`/`create_restore_point`,
`restore_point`/`get_restore_point`, `preview_rollback`/`preview_key_range`, and
`RollbackPreview.confirm`/`apply`/`discard`.  Errors: `RestorePointExistsError`,
`RestorePointNotFoundError`, `InvalidRestorePointError`,
`RollbackConflictError`, `RollbackPreviewError`.

## Module layout

```
lsmdb/
  record.py      logical record encode/decode (single serialization path)
  bloom.py       bloom filter (blake2b + Kirsch-Mitzenmacher double hashing)
  memtable.py    sorted memtable; SortedDict or built-in skip list
  wal.py         append+fsync writer; replay-and-truncate-torn-tail reader
  sstable.py     SSTable writer/reader (footer/index/bloom/block scan)
  merge.py       heap-based k-way merge with seqno dedup + tombstone drop
  manifest.py    atomic manifest load/save, SSTMeta, log number
  compaction.py  pick + execute size-tiered/leveled/hybrid compaction
  rounds.py      explicit rounds, override priority and round.log recovery
  subscriptions.py named byte-range change queues, positions, ack/reclamation
  restore.py     named restore points (fixed formal snapshots) + rollback diffs
  db.py          orchestrator: open/get/put/delete/scan/rounds/tx/flush/compact/close
  errors.py      exception hierarchy
tests/           round-override tests + unit roundtrips + oracle battery + crash tests
bench/bench.py   throughput/latency smoke
demo.py          runnable end-to-end demo
```

## Running it

```bash
# no install needed for the library itself (stdlib only); pytest for tests:
make venv          # create .venv + install pytest (+ optional sortedcontainers)

make demo          # end-to-end feature demo
make test          # full suite: unit + oracle battery + crash tests
make crash         # just the SIGKILL / torn-tail durability proof
make stress        # large 200k-op oracle battery
make bench         # throughput / latency smoke

# or directly:
python demo.py
python -m pytest -q
LSMDB_BATTERY_N=200000 python tests/oracle_test.py
```

### Tests

- **`tests/oracle_test.py`** — drives random `put`/`delete`/`get`/`scan`/`reopen`
  against lsmdb *and* a `dict` oracle, asserting agreement at every step.
  Thresholds are tiny so flushes and compactions fire hundreds of times during
  a run. Parameterized over **both** memtable backends and **all three**
  compaction strategies; ends with a forced full compaction + re-verify.
- **`tests/crash_test.py`** — the headline durability proof: `SIGKILL` a child
  mid-workload and verify the prefix invariant on recovery, plus a torn-WAL-tail
  variant.
- **`tests/unit_*_test.py`** — encode/decode identity, bloom zero-false-negatives
  + fp rate, SSTable get/scan/corruption handling, WAL replay/torn-tail/CRC,
  k-way merge dedup + tombstone rules, memtable + skip-list correctness.

## Limitations (engineer honesty)

- Single machine, single writer process. Not distributed. The new round read
  transactions are process-local fixed views, not cross-process MVCC snapshots.
- Pure-Python performance is modest by design — the project optimizes for
  correctness and readability. Block size, bloom filter, and sparse index are
  the tuning levers; the block reader is a clean seam for a future C/Cython swap.
- On macOS, `fsync` alone does not guarantee platter durability, so `F_FULLFSYNC`
  is used when available. Directory `fsync` (for rename durability) is a no-op on
  some platforms and is guarded.

## License

MIT — see [LICENSE](LICENSE). Author: Vansh Singh.
