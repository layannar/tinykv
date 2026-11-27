import asyncio
import os
import tempfile
import unittest

from tinykv.resp import encode
from tinykv.server import Server


class ServerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.server = Server(port=0)
        await self.server.start()
        self.reader, self.writer = await asyncio.open_connection('127.0.0.1', self.server.port)

    async def asyncTearDown(self):
        self.writer.close()
        await self.server.close()

    async def send(self, raw: bytes, expected: bytes) -> None:
        self.writer.write(raw)
        await self.writer.drain()
        reply = await asyncio.wait_for(self.reader.readexactly(len(expected)), timeout=2)
        self.assertEqual(reply, expected)

    async def test_ping_set_get(self):
        await self.send(encode([b'PING']), b'+PONG\r\n')
        await self.send(encode([b'SET', b'k', b'hello']), b'+OK\r\n')
        await self.send(encode([b'GET', b'k']), b'$5\r\nhello\r\n')

    async def test_pipelining(self):
        commands = b''.join(encode([b'INCR', b'n']) for _ in range(100))
        await self.send(commands, b''.join(b':%d\r\n' % i for i in range(1, 101)))

    async def test_command_split_across_packets(self):
        raw = encode([b'ECHO', b'split'])
        for i in range(len(raw) - 1):
            self.writer.write(raw[i : i + 1])
            await self.writer.drain()
            await asyncio.sleep(0)
        await self.send(raw[-1:], b'$5\r\nsplit\r\n')

    async def test_inline_commands(self):
        await self.send(b'SET greeting hi\r\nGET greeting\r\n', b'+OK\r\n$2\r\nhi\r\n')

    async def test_clients_share_one_keyspace(self):
        reader2, writer2 = await asyncio.open_connection('127.0.0.1', self.server.port)
        await self.send(encode([b'SET', b'shared', b'1']), b'+OK\r\n')
        writer2.write(encode([b'GET', b'shared']))
        self.assertEqual(await reader2.readexactly(7), b'$1\r\n1\r\n')
        writer2.close()

    async def test_protocol_error_closes_connection(self):
        await self.send(b'*1\r\n:oops\r\n', b"-ERR Protocol error: expected '$', got ':'\r\n")
        self.assertEqual(await self.reader.read(), b'')

    async def test_quit(self):
        await self.send(b'QUIT\r\n', b'+OK\r\n')
        self.assertEqual(await self.reader.read(), b'')


class PersistenceServerTest(unittest.IsolatedAsyncioTestCase):
    async def test_restart_restores_data(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'db.aof')
            for round_trip in range(2):
                server = Server(port=0, aof_path=path)
                await server.start()
                reader, writer = await asyncio.open_connection('127.0.0.1', server.port)
                if round_trip == 0:
                    writer.write(encode([b'SET', b'persisted', b'yes']))
                    self.assertEqual(await reader.readexactly(5), b'+OK\r\n')
                else:
                    writer.write(encode([b'GET', b'persisted']))
                    self.assertEqual(await reader.readexactly(9), b'$3\r\nyes\r\n')
                writer.close()
                await server.close()


if __name__ == '__main__':
    unittest.main()
