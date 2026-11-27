"""The keyspace: values plus per-key expiry deadlines.

Expiry works the way Redis does it, with two complementary strategies:

* **Lazy expiry** - every read checks the key's deadline and deletes it if it has passed, so a
  client can never observe an expired value.
* **Active expiry** - a periodic cycle samples keys that have a deadline and deletes the expired
  ones, repeating while more than 25% of a sample was expired. This reclaims memory for keys
  that are never read again, without ever scanning the whole keyspace in one go.
"""

from __future__ import annotations

import random
import time
from collections import deque
from collections.abc import Callable, Iterator

Value = bytes | deque


def wall_clock_ms() -> float:
    return time.time() * 1000


class Store:
    def __init__(self, clock: Callable[[], float] = wall_clock_ms) -> None:
        self._data: dict[bytes, Value] = {}
        # Absolute deadlines in Unix milliseconds. Absolute (not relative) so they survive a
        # restart when replayed from the append-only file.
        self._expires: dict[bytes, int] = {}
        self._clock = clock

    def now_ms(self) -> int:
        return int(self._clock())

    # -- reads ---------------------------------------------------------------------------

    def get(self, key: bytes) -> Value | None:
        if self._expire_if_needed(key):
            return None
        return self._data.get(key)

    def ttl_ms(self, key: bytes) -> int | None:
        """Remaining time to live: None if the key is missing, -1 if it never expires."""
        if self.get(key) is None:
            return None
        deadline = self._expires.get(key)
        return -1 if deadline is None else max(0, deadline - self.now_ms())

    def keys(self) -> list[bytes]:
        return [key for key in list(self._data) if not self._expire_if_needed(key)]

    def items(self) -> Iterator[tuple[bytes, Value, int | None]]:
        """Live (key, value, deadline) triples, used to rewrite the append-only file."""
        for key in self.keys():
            yield key, self._data[key], self._expires.get(key)

    def __len__(self) -> int:
        return len(self.keys())

    # -- writes --------------------------------------------------------------------------

    def set(self, key: bytes, value: Value, *, keep_ttl: bool = False) -> None:
        self._data[key] = value
        if not keep_ttl:
            self._expires.pop(key, None)

    def delete(self, key: bytes) -> bool:
        if self._expire_if_needed(key):
            return False
        return self._remove(key)

    def set_expiry(self, key: bytes, deadline_ms: int) -> bool:
        """Expire `key` at an absolute time. A deadline in the past deletes it immediately."""
        if self.get(key) is None:
            return False
        if deadline_ms <= self.now_ms():
            self._remove(key)
        else:
            self._expires[key] = deadline_ms
        return True

    def persist(self, key: bytes) -> bool:
        if self.get(key) is None:
            return False
        return self._expires.pop(key, None) is not None

    def clear(self) -> None:
        self._data.clear()
        self._expires.clear()

    # -- expiry --------------------------------------------------------------------------

    def active_expire_cycle(self, sample_size: int = 20, max_rounds: int = 16) -> int:
        """Delete a random sample of expired keys; returns how many were removed."""
        removed = 0
        for _ in range(max_rounds):
            if not self._expires:
                break
            sample = random.sample(list(self._expires), min(sample_size, len(self._expires)))
            now = self.now_ms()
            expired = [key for key in sample if self._expires[key] <= now]
            for key in expired:
                self._remove(key)
            removed += len(expired)
            # Stop once the sample suggests that few expired keys remain.
            if len(expired) * 4 <= len(sample):
                break
        return removed

    def _expire_if_needed(self, key: bytes) -> bool:
        deadline = self._expires.get(key)
        if deadline is not None and deadline <= self.now_ms():
            self._remove(key)
            return True
        return False

    def _remove(self, key: bytes) -> bool:
        self._expires.pop(key, None)
        return self._data.pop(key, None) is not None
