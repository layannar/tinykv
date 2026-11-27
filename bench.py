"""Throughput benchmark: N concurrent clients each sending pipelined SET/GET batches.

    python bench.py                     # starts an in-process server
    python bench.py --port 6379         # benchmarks an already running server (e.g. real Redis)
"""

import argparse
import asyncio
import time

from tinykv.resp import encode
from tinykv.server import Server


async def client(port: int, requests: int, pipeline: int, client_id: int) -> None:
    reader, writer = await asyncio.open_connection('127.0.0.1', port)
    sent = 0
    while sent < requests:
        batch = min(pipeline, requests - sent)
        payload = bytearray()
        for i in range(batch):
            key = b'bench:%d:%d' % (client_id, (sent + i) % 1000)
            if i % 2 == 0:
                payload += encode([b'SET', key, b'x' * 32])
            else:
                payload += encode([b'GET', key])
        writer.write(payload)
        await writer.drain()
        # Each reply is one line (+OK, $-1) or a header line plus a value line ($32 + data).
        received = 0
        while received < batch:
            line = await reader.readline()
            if line.startswith(b'$') and line != b'$-1\r\n':
                await reader.readline()
            received += 1
        sent += batch
    writer.close()


async def run(options: argparse.Namespace) -> None:
    server = None
    port = options.port
    if port is None:
        server = Server(port=0)
        await server.start()
        port = server.port
    per_client = options.requests // options.clients
    start = time.perf_counter()
    await asyncio.gather(*(client(port, per_client, options.pipeline, i)
                           for i in range(options.clients)))
    elapsed = time.perf_counter() - start
    total = per_client * options.clients
    print(f'{total:,} requests, {options.clients} clients, pipeline {options.pipeline}: '
          f'{total / elapsed:,.0f} requests/sec')
    if server is not None:
        await server.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int)
    parser.add_argument('--requests', type=int, default=200_000)
    parser.add_argument('--clients', type=int, default=50)
    parser.add_argument('--pipeline', type=int, default=1)
    asyncio.run(run(parser.parse_args()))
