"""RESP2 (REdis Serialization Protocol) parsing and encoding.

The parser is incremental: it is handed whatever bytes have arrived on a socket so far and
either returns one complete command or reports that it needs more data. That makes request
pipelining and commands split across TCP packets work without any special handling.
"""

from __future__ import annotations

__all__ = ['ProtocolError', 'RespError', 'SimpleString', 'encode', 'parse']

MAX_BULK_LENGTH = 512 * 1024 * 1024
MAX_ARRAY_LENGTH = 1024 * 1024


class ProtocolError(Exception):
    """The client sent bytes that are not valid RESP."""


class SimpleString(str):
    """A reply encoded as a RESP simple string (`+OK`) instead of a bulk string."""


class RespError:
    """A reply encoded as a RESP error (`-ERR ...`)."""

    __slots__ = ('message',)

    def __init__(self, message: str) -> None:
        self.message = message

    def __eq__(self, other: object) -> bool:
        return isinstance(other, RespError) and other.message == self.message

    def __repr__(self) -> str:
        return f'RespError({self.message!r})'


def _read_int(buf: bytearray, start: int, end: int, what: str) -> int:
    try:
        return int(buf[start:end])
    except ValueError:
        raise ProtocolError(f'invalid {what}') from None


def parse(buf: bytearray) -> tuple[list[bytes] | None, int]:
    """Parse one command from the front of `buf`.

    Returns `(args, consumed)` for a complete command, or `(None, 0)` if more bytes are needed.
    Both RESP arrays of bulk strings (what real clients send) and inline commands (what you
    type into `telnet` or `nc`) are accepted.
    """
    if not buf:
        return None, 0

    if buf[0] != ord('*'):
        # Inline command: a single line of space-separated words.
        end = buf.find(b'\n')
        if end == -1:
            if len(buf) > 64 * 1024:
                raise ProtocolError('too big inline request')
            return None, 0
        line = bytes(buf[:end]).rstrip(b'\r')
        return line.split(), end + 1

    end = buf.find(b'\r\n')
    if end == -1:
        return None, 0
    count = _read_int(buf, 1, end, 'multibulk length')
    if count > MAX_ARRAY_LENGTH:
        raise ProtocolError('invalid multibulk length')

    pos = end + 2
    args: list[bytes] = []
    for _ in range(max(count, 0)):
        if pos >= len(buf):
            return None, 0
        if buf[pos] != ord('$'):
            raise ProtocolError(f"expected '$', got '{chr(buf[pos])}'")
        end = buf.find(b'\r\n', pos)
        if end == -1:
            return None, 0
        length = _read_int(buf, pos + 1, end, 'bulk length')
        if length < 0 or length > MAX_BULK_LENGTH:
            raise ProtocolError('invalid bulk length')
        start = end + 2
        if len(buf) < start + length + 2:
            return None, 0
        if buf[start + length : start + length + 2] != b'\r\n':
            raise ProtocolError('bulk string is not terminated by CRLF')
        args.append(bytes(buf[start : start + length]))
        pos = start + length + 2
    return args, pos


def encode(value: object) -> bytes:
    """Encode a Python value as a RESP reply.

    None -> null bulk string, SimpleString -> `+...`, RespError -> `-...`, int -> `:n`,
    bytes/str -> bulk string, list/tuple -> array (recursively).
    """
    if value is None:
        return b'$-1\r\n'
    if isinstance(value, SimpleString):
        return b'+' + value.encode() + b'\r\n'
    if isinstance(value, RespError):
        return b'-' + value.message.encode() + b'\r\n'
    if isinstance(value, bool):
        return b':1\r\n' if value else b':0\r\n'
    if isinstance(value, int):
        return b':%d\r\n' % value
    if isinstance(value, str):
        value = value.encode()
    if isinstance(value, (bytes, bytearray)):
        return b'$%d\r\n%s\r\n' % (len(value), value)
    if isinstance(value, (list, tuple)):
        return b'*%d\r\n' % len(value) + b''.join(encode(item) for item in value)
    raise TypeError(f'cannot encode {type(value).__name__} as RESP')
