# tinykv

A small, Redis-compatible key-value server written in pure Python with `asyncio` — no
dependencies. It speaks the real Redis wire protocol (RESP2), so `redis-cli` and standard Redis
client libraries can talk to it.

```console
$ python -m tinykv --aof data.aof
$ redis-cli -p 6379
127.0.0.1:6379> SET session:42 alice EX 60
OK
127.0.0.1:6379> TTL session:42
(integer) 60
127.0.0.1:6379> RPUSH jobs build test deploy
(integer) 3
127.0.0.1:6379> LPOP jobs
"build"
```

No `redis-cli`? Inline commands work over plain TCP too: `nc localhost 6379`, then type `PING`.

## Features

- **RESP2 protocol** with an incremental parser: request pipelining, commands split across TCP
  packets, binary-safe values, and inline commands all work.
- **Concurrent clients** on a single `asyncio` event loop. As in Redis, every command runs to
  completion on one thread, so each command is atomic without locks.
- **Key expiry, the way Redis does it.** Lazy expiry on every read, so an expired value is never
  returned, plus an *active expiry cycle* every 100 ms. The cycle samples 20 keys that have
  deadlines, deletes the expired ones, and repeats while more than 25% of the sample was expired.
  This reclaims memory from keys nobody reads again without ever scanning the whole keyspace.
- **Append-only file persistence** with `always` / `everysec` / `no` fsync policies.
  - Relative expiries (`EX`, `EXPIRE`) are logged as absolute deadlines (`PXAT`, `PEXPIREAT`),
    so a key still expires on time after a restart.
  - A command cut off by a crash at the end of the file is detected and trimmed on startup.
  - `BGREWRITEAOF` compacts the log to the minimum commands that rebuild the current state. It
    writes to a temp file and swaps it in atomically.

### Supported commands

| Group | Commands |
| --- | --- |
| Strings | `GET` `SET [EX\|PX\|PXAT] [NX\|XX] [KEEPTTL]` `INCR` `DECR` `INCRBY` `DECRBY` |
| Lists | `LPUSH` `RPUSH` `LPOP [count]` `RPOP [count]` `LRANGE` `LLEN` |
| Keys | `DEL` `EXISTS` `TYPE` `KEYS pattern` `EXPIRE` `PEXPIRE` `PEXPIREAT` `TTL` `PTTL` `PERSIST` |
| Server | `PING` `ECHO` `DBSIZE` `FLUSHALL` `BGREWRITEAOF` `SELECT 0` `COMMAND` `QUIT` |

Errors match Redis (`WRONGTYPE`, `ERR wrong number of arguments`, and so on), so client
libraries handle them normally.

## Design

```
tinykv/
  resp.py      incremental RESP parser + reply encoder
  store.py     keyspace, expiry deadlines, lazy + active expiry
  commands.py  command table, argument validation, AOF logging of writes
  aof.py       append-only file: append, fsync, replay, crash recovery, compaction
  server.py    asyncio TCP server, pipelined request handling, background timers
```

A write flows through it like this:

1. `server.py` reads bytes from a socket into a per-client buffer.
2. `resp.parse` pulls out every complete command in the buffer.
3. The `Dispatcher` checks each command's arity and runs its handler against the `Store`.
4. Handlers that change data call `ctx.log(...)` with a deterministic form of the command, which
   goes to the AOF.
5. Once the whole batch has run, the AOF is flushed to the OS, and only then are the replies
   written back to the client.

## Running

Requires Python 3.10+.

```sh
python -m tinykv                              # in-memory only, port 6379
python -m tinykv --port 6380 --aof data.aof   # with persistence
python -m tinykv --aof data.aof --fsync always
```

## Tests

37 tests cover the protocol parser, every command, expiry (using an injectable fake clock),
persistence and crash recovery, and the TCP server end to end:

```sh
python -m unittest discover -s tests -t .
```

## Benchmark

```sh
python bench.py --pipeline 1
python bench.py --pipeline 32 --requests 400000
```

These numbers are for 50 concurrent clients sending 50% `SET` and 50% `GET`. The load generator
ran in the same Python process as the server, on Windows with Python 3.14:

| Pipeline depth | Throughput |
| --- | --- |
| 1 | ~4,600 requests/sec |
| 32 | ~43,000 requests/sec |

Pipelining gives roughly a 10× speedup because it removes a network round trip per command,
which is exactly why Redis clients support it. `bench.py --port` can also benchmark a running
server, such as real Redis, for comparison.

## License

MIT
