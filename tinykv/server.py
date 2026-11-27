"""asyncio TCP server: one coroutine per client, a single shared keyspace.

All commands run on the event loop thread, so - like Redis - each command is atomic without any
locks. Clients may pipeline: every complete command in a read is executed and the replies are
written back in one batch.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os

from . import __version__
from .aof import FSYNC_POLICIES, AppendOnlyFile
from .commands import Dispatcher
from .resp import ProtocolError, RespError, SimpleString, encode, parse
from .store import Store

log = logging.getLogger('tinykv')

READ_SIZE = 64 * 1024
MAX_BUFFER = 64 * 1024 * 1024
EXPIRE_INTERVAL = 0.1  # seconds between active-expiry cycles


class Server:
    def __init__(
        self,
        host: str = '127.0.0.1',
        port: int = 6379,
        aof_path: str | None = None,
        fsync: str = 'everysec',
    ) -> None:
        self.host = host
        self.port = port
        self.store = Store()
        self.aof = AppendOnlyFile(aof_path, fsync) if aof_path else None
        self.dispatcher = Dispatcher(self.store, self.aof)
        self._server: asyncio.Server | None = None
        self._tasks: list[asyncio.Task] = []
        self.connected_clients = 0

    async def start(self) -> None:
        if self.aof is not None and os.path.getsize(self.aof.path) > 0:
            replayed = self.aof.load(self.dispatcher)
            log.info('replayed %d commands from %s (%d keys)', replayed, self.aof.path,
                     len(self.store))
        self._server = await asyncio.start_server(self._handle_client, self.host, self.port)
        self.port = self._server.sockets[0].getsockname()[1]
        self._tasks.append(asyncio.create_task(self._expire_loop()))
        if self.aof is not None and self.aof.fsync_policy == 'everysec':
            self._tasks.append(asyncio.create_task(self._fsync_loop()))
        log.info('tinykv %s listening on %s:%d', __version__, self.host, self.port)

    async def serve_forever(self) -> None:
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def close(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        if self.aof is not None:
            self.aof.close()

    async def _expire_loop(self) -> None:
        while True:
            await asyncio.sleep(EXPIRE_INTERVAL)
            self.store.active_expire_cycle()

    async def _fsync_loop(self) -> None:
        assert self.aof is not None
        while True:
            await asyncio.sleep(1)
            self.aof.sync()

    async def _handle_client(self, reader: asyncio.StreamReader,
                             writer: asyncio.StreamWriter) -> None:
        self.connected_clients += 1
        buffer = bytearray()
        try:
            while True:
                data = await reader.read(READ_SIZE)
                if not data:
                    return
                buffer += data
                if len(buffer) > MAX_BUFFER:
                    writer.write(encode(RespError('ERR Protocol error: request too large')))
                    await writer.drain()
                    return

                replies = bytearray()
                quit_requested = False
                while not quit_requested:
                    try:
                        args, consumed = parse(buffer)
                    except ProtocolError as error:
                        replies += encode(RespError(f'ERR Protocol error: {error}'))
                        quit_requested = True
                        break
                    if args is None:
                        break
                    del buffer[:consumed]
                    if not args:
                        continue
                    if args[0].upper() == b'QUIT':
                        replies += encode(SimpleString('OK'))
                        quit_requested = True
                    else:
                        replies += encode(self.dispatcher.execute(args))

                if self.aof is not None:
                    self.aof.flush()
                if replies:
                    writer.write(replies)
                    await writer.drain()
                if quit_requested:
                    return
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            self.connected_clients -= 1
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog='tinykv', description='A Redis-compatible key-value server.')
    parser.add_argument('--host', default='127.0.0.1', help='address to bind (default: 127.0.0.1)')
    parser.add_argument('--port', type=int, default=6379, help='port to listen on (default: 6379)')
    parser.add_argument('--aof', metavar='PATH', help='enable append-only file persistence')
    parser.add_argument('--fsync', choices=FSYNC_POLICIES, default='everysec',
                        help='when to fsync the append-only file (default: everysec)')
    parser.add_argument('--version', action='version', version=f'tinykv {__version__}')
    options = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')

    async def run() -> None:
        server = Server(options.host, options.port, options.aof, options.fsync)
        await server.start()
        try:
            await server.serve_forever()
        finally:
            await server.close()

    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run())
