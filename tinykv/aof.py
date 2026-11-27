"""Append-only file (AOF) persistence.

Every write command is appended to a log in RESP format. On startup the log is replayed through
the normal command dispatcher to rebuild the keyspace. Because the log only ever grows,
`rewrite()` compacts it into the minimum set of commands that recreates the current state,
writing to a temporary file and atomically swapping it in so a crash mid-rewrite never loses data.
"""

from __future__ import annotations

import logging
import os
from collections import deque
from typing import TYPE_CHECKING, BinaryIO

from .resp import ProtocolError, encode, parse

if TYPE_CHECKING:
    from .commands import Dispatcher
    from .store import Store

log = logging.getLogger(__name__)

FSYNC_POLICIES = ('always', 'everysec', 'no')
REWRITE_BATCH = 64  # list items per RPUSH when rewriting


class AppendOnlyFile:
    def __init__(self, path: str, fsync: str = 'everysec') -> None:
        if fsync not in FSYNC_POLICIES:
            raise ValueError(f'fsync must be one of {FSYNC_POLICIES}')
        self.path = path
        self.fsync_policy = fsync
        self._file: BinaryIO = open(path, 'ab')
        self._unsynced = False

    def append(self, args: list[bytes]) -> None:
        self._file.write(encode(args))
        self._unsynced = True

    def flush(self) -> None:
        """Hand buffered writes to the OS. Called after each batch of commands, before replies
        are sent, so an acknowledged write survives a crash of this process."""
        self._file.flush()
        if self.fsync_policy == 'always':
            self.sync()

    def sync(self) -> None:
        """Force the OS to write to disk; survives a power loss. Run every second by default."""
        if self._unsynced:
            self._file.flush()
            os.fsync(self._file.fileno())
            self._unsynced = False

    def load(self, dispatcher: Dispatcher) -> int:
        """Replay the log into `dispatcher`. Returns the number of commands replayed.

        A truncated final command (e.g. from a crash mid-write) is dropped and the file is cut
        back to the last complete command, matching Redis's `aof-load-truncated yes`.
        """
        with open(self.path, 'rb') as file:
            data = bytearray(file.read())
        offset = 0
        replayed = 0
        while data:
            try:
                # Deleting from the front of a bytearray is cheap in CPython, so this stays
                # linear in the file size.
                args, consumed = parse(data)
            except ProtocolError as error:
                raise ValueError(f'corrupt append-only file at byte {offset}: {error}') from None
            if args is None:
                log.warning('append-only file ends with a truncated command; dropping %d bytes',
                            len(data))
                self._file.close()
                with open(self.path, 'r+b') as file:
                    file.truncate(offset)
                self._file = open(self.path, 'ab')
                break
            if args:
                dispatcher.execute(args, replaying=True)
                replayed += 1
            offset += consumed
            del data[:consumed]
        return replayed

    def rewrite(self, store: Store) -> None:
        tmp_path = self.path + '.rewrite'
        with open(tmp_path, 'wb') as tmp:
            for key, value, deadline in store.items():
                if isinstance(value, deque):
                    items = list(value)
                    for start in range(0, len(items), REWRITE_BATCH):
                        tmp.write(encode([b'RPUSH', key, *items[start : start + REWRITE_BATCH]]))
                    if deadline is not None:
                        tmp.write(encode([b'PEXPIREAT', key, str(deadline).encode()]))
                else:
                    command = [b'SET', key, value]
                    if deadline is not None:
                        command += [b'PXAT', str(deadline).encode()]
                    tmp.write(encode(command))
            tmp.flush()
            os.fsync(tmp.fileno())
        self._file.close()
        os.replace(tmp_path, self.path)
        self._file = open(self.path, 'ab')
        self._unsynced = False

    def size(self) -> int:
        self._file.flush()
        return os.path.getsize(self.path)

    def close(self) -> None:
        self.sync()
        self._file.close()
