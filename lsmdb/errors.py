"""Exception hierarchy for lsmdb."""


class LSMDBError(Exception):
    """Base class for all lsmdb errors."""


class CorruptionError(LSMDBError):
    """On-disk data failed an integrity check (CRC, magic, footer)."""


class DatabaseLockedError(LSMDBError):
    """Another process already holds the directory lock."""


class ClosedError(LSMDBError):
    """Operation attempted on a closed database."""


class RoundError(LSMDBError, ValueError):
    """Base class for sampling-round and temporary-overlay errors."""


class InvalidRoundError(RoundError):
    """A round number is negative, non-integer, or moves backwards."""


class OverlayError(RoundError):
    """A round-overlay batch is invalid (empty, duplicate key, bad range)."""


class SubscriptionError(LSMDBError):
    """Base class for key-range change subscription errors."""


class InvalidSubscriptionError(SubscriptionError, ValueError):
    """A subscription name, key interval, batch size, or position is invalid."""


class SubscriptionExistsError(SubscriptionError, ValueError):
    """A subscription with the requested name already exists."""


class SubscriptionNotFoundError(SubscriptionError, KeyError):
    """No subscription with the requested name is registered."""


class SubscriptionPositionError(SubscriptionError, ValueError):
    """A confirmation position is unknown, undelivered, or owned by another
    subscription."""
