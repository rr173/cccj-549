"""Compaction: pick work and execute it crash-safely.

Two strategies, selectable; default "hybrid" (size-tiered at L0, leveled
below — RocksDB-ish).

The execution helpers here are pure given a manifest + a way to open readers:
they build NEW files and return the list of new SSTMeta + obsolete file ids.
The DB performs the atomic manifest swap and the file deletes.
"""

import os

from .bloom import BloomFilter
from .merge import kway_merge
from .sstable import SSTableReader, SSTableWriter


def _sst_path(dir_path, file_id):
    return os.path.join(dir_path, "sst_%06d.sst" % file_id)


def pick_l0(manifest, l0_trigger):
    """Return list of L0 metas to compact, or None. Triggers when L0 is full."""
    l0 = manifest.levels[0]
    if len(l0) < l0_trigger:
        return None
    return list(l0)


def overlapping_in_level(level_metas, lo, hi):
    """Return metas in a level whose range overlaps [lo, hi]."""
    return [m for m in level_metas if m.overlaps(lo, hi)]


def pick_leveled(manifest, level, base_level_bytes, fanout, avg_record_bytes=64):
    """Return (source_meta, overlapping_targets) for Ln->Ln+1, or None."""
    if level >= len(manifest.levels):
        return None
    metas = manifest.levels[level]
    if not metas:
        return None
    limit = base_level_bytes * (fanout ** max(0, level - 1))
    cur_bytes = manifest.level_bytes_estimate(level, avg_record_bytes)
    if cur_bytes <= limit:
        return None
    # pick the file with the largest entry count to make progress fastest
    source = max(metas, key=lambda m: m.n)
    manifest.ensure_level(level + 1)
    targets = overlapping_in_level(
        manifest.levels[level + 1], source.min_key, source.max_key
    )
    return source, targets


def execute_merge(dir_path, input_metas, alloc_id, target_file_size,
                  bloom_fp_rate, drop_tombstones, block_size=4096):
    """K-way merge `input_metas` into new files.

    Returns (new_metas, new_file_ids). Does NOT touch the manifest or delete
    inputs — the caller commits via the manifest then removes obsolete files.
    """
    from .manifest import SSTMeta

    readers = []
    new_files = []  # list of (SSTMeta, path)
    writer = None
    bloom = None
    cur_id = None
    cur_min = None
    cur_max = None
    cur_seqlo = None
    cur_seqhi = None
    cur_n = 0
    # roughly estimate keys per file for bloom sizing
    est_total = sum(m.n for m in input_metas) or 1
    est_per_file = max(1, min(est_total, target_file_size // 64 or 1))

    def start_writer():
        nonlocal writer, bloom, cur_id, cur_min, cur_max, cur_seqlo, cur_seqhi, cur_n
        cur_id = alloc_id()
        path = _sst_path(dir_path, cur_id)
        writer = SSTableWriter(path, block_size=block_size)
        bloom = BloomFilter.create(est_per_file, bloom_fp_rate)
        cur_min = cur_max = None
        cur_seqlo = cur_seqhi = None
        cur_n = 0

    def finish_writer():
        nonlocal writer, bloom, cur_id, cur_n
        if writer is None:
            return
        writer.finalize(bloom)
        meta = SSTMeta(cur_id, cur_min, cur_max, cur_seqlo, cur_seqhi, cur_n)
        new_files.append((meta, writer.path))
        writer = None
        bloom = None

    try:
        for m in input_metas:
            readers.append(SSTableReader(_sst_path(dir_path, m.id)))
        merged = kway_merge(
            [r.iter_all_full() for r in readers], drop_tombstones=drop_tombstones
        )
        for rec in merged:
            op, seqno, key, value, expire_at = rec
            if writer is None:
                start_writer()
            writer.add(op, seqno, key, value, expire_at)
            bloom.add(key)
            if cur_min is None:
                cur_min = key
            cur_max = key
            if cur_seqlo is None or seqno < cur_seqlo:
                cur_seqlo = seqno
            if cur_seqhi is None or seqno > cur_seqhi:
                cur_seqhi = seqno
            cur_n += 1
            if writer._offset >= target_file_size:
                finish_writer()
        finish_writer()
    except Exception:
        # roll back: abort any in-progress writer and delete partials
        if writer is not None:
            writer.abort()
        for _, path in new_files:
            try:
                os.remove(path)
            except OSError:
                pass
        for r in readers:
            r.close()
        raise

    for r in readers:
        r.close()

    new_metas = [meta for meta, _ in new_files]
    new_ids = [meta.id for meta in new_metas]
    return new_metas, new_ids
