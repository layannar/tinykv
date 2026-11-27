"""Command table and dispatcher.

Each handler receives the dispatcher context and the command's arguments (without the command
name) and returns a reply value for `resp.encode`. Handlers that change data call `ctx.log()`
with the command to write to the append-only file. Relative expiries (EX, EXPIRE, ...) are
logged as absolute deadlines (PXAT, PEXPIREAT) so replaying the log later gives the same result.
"""

from __future__ import annotations

import fnmatch
from collections import deque
from collections.abc import Callable
from itertools import islice
from typing import TYPE_CHECKING

from .resp import RespError, SimpleString
from .store import Store

if TYPE_CHECKING:
    from .aof import AppendOnlyFile

OK = SimpleString('OK')
WRONGTYPE = RespError('WRONGTYPE Operation against a key holding the wrong kind of value')
NOT_AN_INTEGER = RespError('ERR value is not an integer or out of range')
SYNTAX_ERROR = RespError('ERR syntax error')

INT64_MIN, INT64_MAX = -(2**63), 2**63 - 1


class CommandError(Exception):
    def __init__(self, reply: RespError) -> None:
        super().__init__(reply.message)
        self.reply = reply


Handler = Callable[['Dispatcher', list[bytes]], object]
COMMANDS: dict[str, tuple[Handler, int]] = {}


def command(name: str, arity: int) -> Callable[[Handler], Handler]:
    """Register a handler. Arity counts the command name, like Redis: N means exactly N
    arguments, -N means at least N."""

    def register(handler: Handler) -> Handler:
        COMMANDS[name] = (handler, arity)
        return handler

    return register


class Dispatcher:
    def __init__(self, store: Store, aof: AppendOnlyFile | None = None) -> None:
        self.store = store
        self.aof = aof
        self._pending_log: list[list[bytes]] = []

    def execute(self, args: list[bytes], *, replaying: bool = False) -> object:
        name = args[0].decode('utf-8', 'replace').lower()
        entry = COMMANDS.get(name)
        if entry is None:
            return RespError(f"ERR unknown command '{args[0].decode('utf-8', 'replace')}'")
        handler, arity = entry
        if (arity > 0 and len(args) != arity) or (arity < 0 and len(args) < -arity):
            return RespError(f"ERR wrong number of arguments for '{name}' command")

        self._pending_log.clear()
        try:
            reply = handler(self, args[1:])
        except CommandError as error:
            return error.reply
        if self.aof is not None and not replaying:
            for logged in self._pending_log:
                self.aof.append(logged)
        return reply

    def log(self, *args: bytes) -> None:
        self._pending_log.append(list(args))


# -- helpers -------------------------------------------------------------------------------


def to_int(value: bytes) -> int:
    try:
        number = int(value)
    except ValueError:
        raise CommandError(NOT_AN_INTEGER) from None
    if not INT64_MIN <= number <= INT64_MAX:
        raise CommandError(NOT_AN_INTEGER)
    return number


def get_string(ctx: Dispatcher, key: bytes) -> bytes | None:
    value = ctx.store.get(key)
    if value is not None and not isinstance(value, bytes):
        raise CommandError(WRONGTYPE)
    return value


def get_list(ctx: Dispatcher, key: bytes) -> deque | None:
    value = ctx.store.get(key)
    if value is not None and not isinstance(value, deque):
        raise CommandError(WRONGTYPE)
    return value


def b(number: int) -> bytes:
    return str(number).encode()


# -- connection & server -------------------------------------------------------------------


@command('ping', -1)
def ping(ctx: Dispatcher, args: list[bytes]) -> object:
    if len(args) > 1:
        return RespError("ERR wrong number of arguments for 'ping' command")
    return args[0] if args else SimpleString('PONG')


@command('echo', 2)
def echo(ctx: Dispatcher, args: list[bytes]) -> object:
    return args[0]


@command('select', 2)
def select(ctx: Dispatcher, args: list[bytes]) -> object:
    # A single database, but accept SELECT 0 so clients that always send it still work.
    if to_int(args[0]) != 0:
        return RespError('ERR DB index is out of range')
    return OK


@command('command', -1)
def command_info(ctx: Dispatcher, args: list[bytes]) -> object:
    # redis-cli sends COMMAND DOCS on connect; an empty reply is enough for it to work.
    return []


@command('dbsize', 1)
def dbsize(ctx: Dispatcher, args: list[bytes]) -> object:
    return len(ctx.store)


@command('flushall', -1)
def flushall(ctx: Dispatcher, args: list[bytes]) -> object:
    ctx.store.clear()
    ctx.log(b'FLUSHALL')
    return OK


@command('bgrewriteaof', 1)
def bgrewriteaof(ctx: Dispatcher, args: list[bytes]) -> object:
    if ctx.aof is None:
        return RespError('ERR append-only file is disabled')
    ctx.aof.rewrite(ctx.store)
    return SimpleString('Append only file rewritten')


# -- keys ----------------------------------------------------------------------------------


@command('del', -2)
def delete(ctx: Dispatcher, args: list[bytes]) -> object:
    deleted = [key for key in args if ctx.store.delete(key)]
    if deleted:
        ctx.log(b'DEL', *deleted)
    return len(deleted)


@command('exists', -2)
def exists(ctx: Dispatcher, args: list[bytes]) -> object:
    return sum(1 for key in args if ctx.store.get(key) is not None)


@command('type', 2)
def key_type(ctx: Dispatcher, args: list[bytes]) -> object:
    value = ctx.store.get(args[0])
    if value is None:
        return SimpleString('none')
    return SimpleString('string' if isinstance(value, bytes) else 'list')


@command('keys', 2)
def keys(ctx: Dispatcher, args: list[bytes]) -> object:
    pattern = args[0].decode('latin-1')
    return [key for key in ctx.store.keys() if fnmatch.fnmatchcase(key.decode('latin-1'), pattern)]


def _expire(ctx: Dispatcher, key: bytes, deadline_ms: int) -> int:
    if not ctx.store.set_expiry(key, deadline_ms):
        return 0
    ctx.log(b'PEXPIREAT', key, b(deadline_ms))
    return 1


@command('expire', 3)
def expire(ctx: Dispatcher, args: list[bytes]) -> object:
    return _expire(ctx, args[0], ctx.store.now_ms() + to_int(args[1]) * 1000)


@command('pexpire', 3)
def pexpire(ctx: Dispatcher, args: list[bytes]) -> object:
    return _expire(ctx, args[0], ctx.store.now_ms() + to_int(args[1]))


@command('pexpireat', 3)
def pexpireat(ctx: Dispatcher, args: list[bytes]) -> object:
    return _expire(ctx, args[0], to_int(args[1]))


@command('ttl', 2)
def ttl(ctx: Dispatcher, args: list[bytes]) -> object:
    remaining = ctx.store.ttl_ms(args[0])
    if remaining is None:
        return -2
    return -1 if remaining == -1 else (remaining + 500) // 1000


@command('pttl', 2)
def pttl(ctx: Dispatcher, args: list[bytes]) -> object:
    remaining = ctx.store.ttl_ms(args[0])
    return -2 if remaining is None else remaining


@command('persist', 2)
def persist(ctx: Dispatcher, args: list[bytes]) -> object:
    if not ctx.store.persist(args[0]):
        return 0
    ctx.log(b'PERSIST', args[0])
    return 1


# -- strings -------------------------------------------------------------------------------


@command('get', 2)
def get(ctx: Dispatcher, args: list[bytes]) -> object:
    return get_string(ctx, args[0])


@command('set', -3)
def set_(ctx: Dispatcher, args: list[bytes]) -> object:
    key, value, options = args[0], args[1], args[2:]
    deadline: int | None = None
    nx = xx = keep_ttl = False
    i = 0
    while i < len(options):
        option = options[i].upper()
        has_arg = i + 1 < len(options)
        if option in (b'EX', b'PX', b'PXAT') and has_arg and deadline is None and not keep_ttl:
            amount = to_int(options[i + 1])
            if amount <= 0:
                return RespError("ERR invalid expire time in 'set' command")
            now = ctx.store.now_ms()
            deadline = {b'EX': now + amount * 1000, b'PX': now + amount, b'PXAT': amount}[option]
            i += 2
        elif option == b'NX' and not xx:
            nx = True
            i += 1
        elif option == b'XX' and not nx:
            xx = True
            i += 1
        elif option == b'KEEPTTL' and deadline is None:
            keep_ttl = True
            i += 1
        else:
            return SYNTAX_ERROR

    present = ctx.store.get(key) is not None
    if (nx and present) or (xx and not present):
        return None

    ctx.store.set(key, value, keep_ttl=keep_ttl)
    logged = [b'SET', key, value]
    if deadline is not None:
        ctx.store.set_expiry(key, deadline)
        logged += [b'PXAT', b(deadline)]
    elif keep_ttl:
        logged.append(b'KEEPTTL')
    ctx.log(*logged)
    return OK


def _increment(ctx: Dispatcher, key: bytes, delta: int) -> int:
    current = get_string(ctx, key)
    number = 0 if current is None else to_int(current)
    number += delta
    if not INT64_MIN <= number <= INT64_MAX:
        raise CommandError(RespError('ERR increment or decrement would overflow'))
    encoded = b(number)
    ctx.store.set(key, encoded, keep_ttl=True)
    ctx.log(b'SET', key, encoded, b'KEEPTTL')
    return number


@command('incr', 2)
def incr(ctx: Dispatcher, args: list[bytes]) -> object:
    return _increment(ctx, args[0], 1)


@command('decr', 2)
def decr(ctx: Dispatcher, args: list[bytes]) -> object:
    return _increment(ctx, args[0], -1)


@command('incrby', 3)
def incrby(ctx: Dispatcher, args: list[bytes]) -> object:
    return _increment(ctx, args[0], to_int(args[1]))


@command('decrby', 3)
def decrby(ctx: Dispatcher, args: list[bytes]) -> object:
    return _increment(ctx, args[0], -to_int(args[1]))


# -- lists ---------------------------------------------------------------------------------


def _push(ctx: Dispatcher, args: list[bytes], *, left: bool) -> int:
    key, values = args[0], args[1:]
    items = get_list(ctx, key)
    if items is None:
        items = deque()
        ctx.store.set(key, items)
    if left:
        items.extendleft(values)
    else:
        items.extend(values)
    ctx.log(b'LPUSH' if left else b'RPUSH', key, *values)
    return len(items)


@command('lpush', -3)
def lpush(ctx: Dispatcher, args: list[bytes]) -> object:
    return _push(ctx, args, left=True)


@command('rpush', -3)
def rpush(ctx: Dispatcher, args: list[bytes]) -> object:
    return _push(ctx, args, left=False)


def _pop(ctx: Dispatcher, args: list[bytes], *, left: bool) -> object:
    if len(args) > 2:
        return SYNTAX_ERROR
    key = args[0]
    count = to_int(args[1]) if len(args) == 2 else None
    if count is not None and count < 0:
        return RespError('ERR value is out of range, must be positive')
    items = get_list(ctx, key)
    if items is None:
        return None
    n = 1 if count is None else min(count, len(items))
    popped = [items.popleft() if left else items.pop() for _ in range(n)]
    if not items:
        ctx.store.delete(key)
    if popped:
        ctx.log(b'LPOP' if left else b'RPOP', key, b(n))
    return popped[0] if count is None else popped


@command('lpop', -2)
def lpop(ctx: Dispatcher, args: list[bytes]) -> object:
    return _pop(ctx, args, left=True)


@command('rpop', -2)
def rpop(ctx: Dispatcher, args: list[bytes]) -> object:
    return _pop(ctx, args, left=False)


@command('llen', 2)
def llen(ctx: Dispatcher, args: list[bytes]) -> object:
    items = get_list(ctx, args[0])
    return 0 if items is None else len(items)


@command('lrange', 4)
def lrange(ctx: Dispatcher, args: list[bytes]) -> object:
    items = get_list(ctx, args[0])
    start, stop = to_int(args[1]), to_int(args[2])
    if items is None:
        return []
    n = len(items)
    if start < 0:
        start = max(n + start, 0)
    if stop < 0:
        stop = n + stop
    stop = min(stop, n - 1)
    if start > stop:
        return []
    return list(islice(items, start, stop + 1))
