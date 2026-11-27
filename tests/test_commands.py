import unittest

from tinykv.commands import Dispatcher
from tinykv.resp import RespError, SimpleString
from tinykv.store import Store


class FakeClock:
    def __init__(self, now_ms: int = 1_000_000) -> None:
        self.now = now_ms

    def __call__(self) -> float:
        return self.now


class CommandTestCase(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.store = Store(clock=self.clock)
        self.db = Dispatcher(self.store)

    def run_command(self, *args):
        return self.db.execute([a if isinstance(a, bytes) else str(a).encode() for a in args])

    def assertError(self, reply, prefix):
        self.assertIsInstance(reply, RespError)
        self.assertTrue(reply.message.startswith(prefix), reply.message)


class StringCommandsTest(CommandTestCase):
    def test_set_and_get(self):
        self.assertEqual(self.run_command('SET', 'k', 'v'), SimpleString('OK'))
        self.assertEqual(self.run_command('GET', 'k'), b'v')
        self.assertIsNone(self.run_command('GET', 'missing'))

    def test_set_nx_and_xx(self):
        self.assertIsNone(self.run_command('SET', 'k', 'v', 'XX'))
        self.assertEqual(self.run_command('SET', 'k', 'v', 'NX'), SimpleString('OK'))
        self.assertIsNone(self.run_command('SET', 'k', 'other', 'NX'))
        self.assertEqual(self.run_command('GET', 'k'), b'v')
        self.assertError(self.run_command('SET', 'k', 'v', 'NX', 'XX'), 'ERR syntax error')

    def test_set_with_expiry(self):
        self.run_command('SET', 'k', 'v', 'EX', 10)
        self.assertEqual(self.run_command('TTL', 'k'), 10)
        self.clock.now += 9_999
        self.assertEqual(self.run_command('GET', 'k'), b'v')
        self.clock.now += 1
        self.assertIsNone(self.run_command('GET', 'k'))
        self.assertEqual(self.run_command('TTL', 'k'), -2)

    def test_plain_set_clears_ttl_but_keepttl_keeps_it(self):
        self.run_command('SET', 'k', 'v', 'PX', 500)
        self.run_command('SET', 'k', 'v2', 'KEEPTTL')
        self.assertEqual(self.run_command('PTTL', 'k'), 500)
        self.run_command('SET', 'k', 'v3')
        self.assertEqual(self.run_command('TTL', 'k'), -1)

    def test_incr_family(self):
        self.assertEqual(self.run_command('INCR', 'n'), 1)
        self.assertEqual(self.run_command('INCRBY', 'n', 41), 42)
        self.assertEqual(self.run_command('DECR', 'n'), 41)
        self.assertEqual(self.run_command('DECRBY', 'n', 50), -9)
        self.assertEqual(self.run_command('GET', 'n'), b'-9')

    def test_incr_rejects_non_integers_and_overflow(self):
        self.run_command('SET', 'k', 'abc')
        self.assertError(self.run_command('INCR', 'k'), 'ERR value is not an integer')
        self.run_command('SET', 'big', str(2**63 - 1))
        self.assertError(self.run_command('INCR', 'big'), 'ERR increment or decrement would overflow')

    def test_incr_preserves_ttl(self):
        self.run_command('SET', 'n', 1, 'EX', 100)
        self.run_command('INCR', 'n')
        self.assertEqual(self.run_command('TTL', 'n'), 100)


class KeyCommandsTest(CommandTestCase):
    def test_del_and_exists(self):
        self.run_command('SET', 'a', 1)
        self.run_command('SET', 'b', 2)
        self.assertEqual(self.run_command('EXISTS', 'a', 'b', 'c', 'a'), 3)
        self.assertEqual(self.run_command('DEL', 'a', 'c'), 1)
        self.assertEqual(self.run_command('DBSIZE'), 1)

    def test_expire_ttl_persist(self):
        self.assertEqual(self.run_command('EXPIRE', 'missing', 5), 0)
        self.run_command('SET', 'k', 'v')
        self.assertEqual(self.run_command('EXPIRE', 'k', 5), 1)
        self.assertEqual(self.run_command('PTTL', 'k'), 5000)
        self.assertEqual(self.run_command('PERSIST', 'k'), 1)
        self.assertEqual(self.run_command('TTL', 'k'), -1)
        self.assertEqual(self.run_command('PERSIST', 'k'), 0)

    def test_expire_in_the_past_deletes(self):
        self.run_command('SET', 'k', 'v')
        self.assertEqual(self.run_command('EXPIRE', 'k', -1), 1)
        self.assertEqual(self.run_command('EXISTS', 'k'), 0)

    def test_keys_pattern_and_type(self):
        for key in ('user:1', 'user:2', 'session:1'):
            self.run_command('SET', key, 'x')
        self.run_command('RPUSH', 'queue', 'a')
        self.assertEqual(sorted(self.run_command('KEYS', 'user:*')), [b'user:1', b'user:2'])
        self.assertEqual(self.run_command('TYPE', 'user:1'), SimpleString('string'))
        self.assertEqual(self.run_command('TYPE', 'queue'), SimpleString('list'))
        self.assertEqual(self.run_command('TYPE', 'nope'), SimpleString('none'))

    def test_flushall(self):
        self.run_command('SET', 'k', 'v')
        self.run_command('FLUSHALL')
        self.assertEqual(self.run_command('DBSIZE'), 0)


class ListCommandsTest(CommandTestCase):
    def test_push_and_range(self):
        self.assertEqual(self.run_command('RPUSH', 'l', 'b', 'c'), 2)
        self.assertEqual(self.run_command('LPUSH', 'l', 'a', 'z'), 4)
        self.assertEqual(self.run_command('LRANGE', 'l', 0, -1), [b'z', b'a', b'b', b'c'])
        self.assertEqual(self.run_command('LRANGE', 'l', 1, 2), [b'a', b'b'])
        self.assertEqual(self.run_command('LRANGE', 'l', -2, 100), [b'b', b'c'])
        self.assertEqual(self.run_command('LRANGE', 'l', 5, 10), [])
        self.assertEqual(self.run_command('LLEN', 'l'), 4)

    def test_pop_and_auto_delete_empty_list(self):
        self.run_command('RPUSH', 'l', 'a', 'b', 'c')
        self.assertEqual(self.run_command('LPOP', 'l'), b'a')
        self.assertEqual(self.run_command('RPOP', 'l', 5), [b'c', b'b'])
        self.assertEqual(self.run_command('EXISTS', 'l'), 0)
        self.assertIsNone(self.run_command('LPOP', 'l'))

    def test_wrong_type(self):
        self.run_command('SET', 's', 'v')
        self.assertError(self.run_command('LPUSH', 's', 'x'), 'WRONGTYPE')
        self.run_command('RPUSH', 'l', 'x')
        self.assertError(self.run_command('GET', 'l'), 'WRONGTYPE')
        self.assertError(self.run_command('INCR', 'l'), 'WRONGTYPE')


class DispatchTest(CommandTestCase):
    def test_unknown_command_and_arity(self):
        self.assertError(self.run_command('FLY'), "ERR unknown command 'FLY'")
        self.assertError(self.run_command('GET'), "ERR wrong number of arguments for 'get'")
        self.assertError(self.run_command('GET', 'a', 'b'), "ERR wrong number of arguments")

    def test_commands_are_case_insensitive(self):
        self.assertEqual(self.run_command('ping'), SimpleString('PONG'))
        self.assertEqual(self.run_command('PiNg', 'hello'), b'hello')


class ActiveExpiryTest(CommandTestCase):
    def test_cycle_removes_expired_keys_without_reads(self):
        for i in range(100):
            self.run_command('SET', f'temp:{i}', 'x', 'PX', 10)
        self.run_command('SET', 'keep', 'x', 'EX', 60)
        self.clock.now += 11
        removed = sum(self.store.active_expire_cycle() for _ in range(20))
        self.assertEqual(removed, 100)
        self.assertEqual(self.store._expires.keys(), {b'keep'})


if __name__ == '__main__':
    unittest.main()
