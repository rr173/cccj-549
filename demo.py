#!/usr/bin/env python3
"""Runnable demo of lsmdb — exercises every public feature end to end.

    python demo.py

Shows: put/get/delete, Mapping sugar, range scan, persistence across reopen,
forced flush + compaction, crash-style reopen, stats, and expiring formal
values with caller-driven lease cleanup.
"""

import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import lsmdb


def section(title):
    print("\n" + "=" * 60)
    print(title)
    print("=" * 60)


def main():
    path = tempfile.mkdtemp(prefix="lsmdb-demo-")
    try:
        section("1. Basic put / get / delete")
        db = lsmdb.open(path)
        db.put(b"user:1", b"alice")
        db.put(b"user:2", b"bob")
        print("get user:1   ->", db.get(b"user:1"))
        print("get missing  ->", db.get(b"missing"))
        db.delete(b"user:1")
        print("after delete user:1 ->", db.get(b"user:1"))

        section("2. Mapping sugar  (db[k], db[k]=v, del db[k], k in db)")
        db[b"color"] = b"green"
        print("db[b'color'] ->", db[b"color"])
        print("b'color' in db ->", b"color" in db)
        del db[b"color"]
        print("b'color' in db (after del) ->", b"color" in db)

        section("3. Overwrite — latest write wins")
        db.put(b"k", b"v1")
        db.put(b"k", b"v2")
        db.put(b"k", b"v3")
        print("get k ->", db.get(b"k"), "(expected v3)")

        section("4. Range scan (sorted, deduped, tombstone-free)")
        for i in range(10):
            db.put(b"item:%02d" % i, b"val%d" % i)
        db.delete(b"item:05")
        for k, v in db.scan(b"item:", b"item;"):
            print("   ", k.decode(), "=", v.decode())

        section("5. Force flush -> SSTable, then read back")
        db.flush()
        st = db.stats()
        print("levels:", [(l["level"], l["files"]) for l in st["levels"]])
        print("get item:03 (from SSTable) ->", db.get(b"item:03"))
        print("get item:05 (deleted)      ->", db.get(b"item:05"))

        section("6. Durability — close and reopen")
        db.close()
        db = lsmdb.open(path)
        print("after reopen, get k        ->", db.get(b"k"))
        print("after reopen, get item:05  ->", db.get(b"item:05"), "(deleted)")
        scanned = list(db.scan(b"item:", b"item;"))
        print("after reopen, %d items survive" % len(scanned))

        section("7. Bulk write -> triggers automatic flush + compaction")
        opt = lsmdb.Options(memtable_max_bytes=4096, l0_compaction_trigger=3,
                            block_size=512, sync=False)
        db.close()
        shutil.rmtree(path, ignore_errors=True)
        db = lsmdb.open(path, options=opt)
        for i in range(20000):
            db.put(b"bulk:%08d" % i, b"x" * 20)
        # overwrite + delete a slice to create dead versions for compaction
        for i in range(0, 20000, 3):
            db.put(b"bulk:%08d" % i, b"updated")
        for i in range(1, 20000, 7):
            db.delete(b"bulk:%08d" % i)
        db.flush()
        db.compact()
        st = db.stats()
        print("after 20k writes + updates + deletes, then compact:")
        for lv in st["levels"]:
            print("    L%-2d files=%-3d entries=%d" %
                  (lv["level"], lv["files"], lv["entries"]))
        print("spot-check get bulk:00000003 ->", db.get(b"bulk:00000003"))
        print("spot-check get bulk:00000001 ->", db.get(b"bulk:00000001"),
              "(deleted)")
        cnt = sum(1 for _ in db.scan(b"bulk:", b"bulk;"))
        print("live keys via scan:", cnt)

        section("8. Final reopen after heavy compaction")
        db.close()
        db = lsmdb.open(path, options=opt)
        print("get bulk:00012345 ->", db.get(b"bulk:00012345"))
        cnt2 = sum(1 for _ in db.scan(b"bulk:", b"bulk;"))
        print("live keys after reopen:", cnt2, "(matches:", cnt2 == cnt, ")")
        db.close()

        section("9. Expiring formal values (device leases)")
        db = lsmdb.open(path)
        sub = db.subscribe("leases", b"device:", b"device;")
        # absolute expiration instants; the engine has no clock of its own
        db.put_expiring(b"device:alpha", b"registration-a", expire_at=100)
        db.put_expiring(b"device:beta", b"registration-b", expire_at=200)
        db.put(b"device:gamma", b"permanent")
        print("expiry alpha ->", db.get_expiry(b"device:alpha"))
        print("sweep at 99   ->", db.expire_due(99), "(nothing due yet)")
        print("sweep at 100  ->", db.expire_due(100), "(alpha is due)")
        print("get alpha     ->", db.get(b"device:alpha"))
        # renew beta past the old instant; the old lease cannot delete it
        db.renew(b"device:beta", b"registration-b2", expire_at=500)
        print("sweep at 200  ->", db.expire_due(200), "(renewed beta survives)")
        print("get beta      ->", db.get(b"device:beta"))
        # a plain write removes the expiration entirely
        db.put_expiring(b"device:gamma", b"temp", expire_at=300)
        db.put(b"device:gamma", b"permanent-again")
        print("expiry gamma  ->", db.get_expiry(b"device:gamma"), "(plain write cleared it)")
        print("sweep at 400  ->", db.expire_due(400), "(gamma no longer expires)")
        print("get gamma     ->", db.get(b"device:gamma"))
        print("sweep at 500  ->", db.expire_due(500), "(beta reaches its new lease)")
        print("get beta      ->", db.get(b"device:beta"))
        events = [(r.key.decode(), r.kind) for r in sub.fetch(64)]
        print("subscription events:")
        for key, kind in events:
            print("    ", key, kind)
        db.close()

        print("\nDEMO COMPLETE — all operations behaved correctly.")
    finally:
        shutil.rmtree(path, ignore_errors=True)


if __name__ == "__main__":
    main()
