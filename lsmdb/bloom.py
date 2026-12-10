"""Bloom filter for SSTable key membership.

Uses Kirsch-Mitzenmacher double hashing: one blake2b(key, 16) split into two
64-bit halves h1, h2, then g_i = h1 + i*h2 (mod m). Fast — no per-k rehash.

Serialized form (little-endian):

    magic:   4 bytes b"BLM1"
    m:       8 bytes  (number of bits)
    k:       4 bytes  (number of hash functions)
    n:       8 bytes  (number of keys added, informational)
    bits:    ceil(m/8) bytes
"""

import hashlib
import math
import struct

_MAGIC = b"BLM1"
_HEADER = struct.Struct("<4sQIQ")


class BloomFilter:
    def __init__(self, m, k, n=0, bits=None):
        self.m = m
        self.k = k
        self.n = n
        nbytes = (m + 7) // 8
        self.bits = bytearray(nbytes) if bits is None else bits

    @classmethod
    def create(cls, n, fp_rate=0.01):
        """Build an empty filter sized for `n` keys at `fp_rate`."""
        n = max(1, n)
        fp_rate = min(max(fp_rate, 1e-6), 0.5)
        # optimal m and k
        m = math.ceil(-(n * math.log(fp_rate)) / (math.log(2) ** 2))
        m = max(8, m)
        k = max(1, round((m / n) * math.log(2)))
        return cls(m, k, 0)

    def _hashes(self, key):
        d = hashlib.blake2b(key, digest_size=16).digest()
        h1 = int.from_bytes(d[:8], "little")
        h2 = int.from_bytes(d[8:], "little")
        m = self.m
        for i in range(self.k):
            yield (h1 + i * h2) % m

    def add(self, key):
        bits = self.bits
        for g in self._hashes(key):
            bits[g >> 3] |= 1 << (g & 7)
        self.n += 1

    def __contains__(self, key):
        bits = self.bits
        for g in self._hashes(key):
            if not (bits[g >> 3] & (1 << (g & 7))):
                return False
        return True

    def to_bytes(self):
        return _HEADER.pack(_MAGIC, self.m, self.k, self.n) + bytes(self.bits)

    @classmethod
    def from_bytes(cls, buf):
        magic, m, k, n = _HEADER.unpack_from(buf, 0)
        if magic != _MAGIC:
            raise ValueError("bad bloom magic")
        bits = bytearray(buf[_HEADER.size:])
        return cls(m, k, n, bits)

    def estimated_fp_rate(self):
        """Current theoretical false-positive rate given keys added."""
        if self.n == 0:
            return 0.0
        return (1 - math.exp(-self.k * self.n / self.m)) ** self.k
