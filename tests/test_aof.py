import os
import tempfile
import unittest

from tinykv.aof import AppendOnlyFile
from tinykv.commands import Dispatcher
from tinykv.store import Store


class AppendOnlyFileTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = os.path.join(directory.name, 'test.aof')
        self.now = 1_000_000

    def open_db(self):
        aof = AppendOnlyFile(self.path)
        self.addCleanup(aof._file.close)
        db = Dispatcher(Store(clock=lambda: self.now), aof)
        aof.load(db)
        return db, aof

    def run_commands(self, db, *commands):
        for command in commands:
            db.execute([part.encode() for part in command.split()])
        db.aof.flush()

    def test_state_survives_restart(self):
        db, aof = self.open_db()
        self.run_commands(db, 'SET a 1', 'INCR a', 'RPUSH l x y z', 'LPOP l', 'SET gone 1',
                          'DEL gone')
        aof.close()

        db, _ = self.open_db()
        self.assertEqual(db.execute([b'GET', b'a']), b'2')
        self.assertEqual(db.execute([b'LRANGE', b'l', b'0', b'-1']), [b'y', b'z'])
        self.assertEqual(db.execute([b'EXISTS', b'gone']), 0)

    def test_relative_expiry_is_stored_as_an_absolute_deadline(self):
        db, aof = self.open_db()
        self.run_commands(db, 'SET session token EX 10', 'SET counter 0', 'EXPIRE counter 20')
        aof.close()

        # Restart 15 seconds later: `session` must be gone and `counter` must have 5s left.
        self.now += 15_000
        db, _ = self.open_db()
        self.assertIsNone(db.execute([b'GET', b'session']))
        self.assertEqual(db.execute([b'TTL', b'counter']), 5)

    def test_truncated_tail_is_dropped(self):
        db, aof = self.open_db()
        self.run_commands(db, 'SET a 1')
        aof.close()
        with open(self.path, 'ab') as file:
            file.write(b'*3\r\n$3\r\nSET\r\n$1\r\nb')  # crash in the middle of a write
        good_size = os.path.getsize(self.path) - len(b'*3\r\n$3\r\nSET\r\n$1\r\nb')

        db, aof = self.open_db()
        self.assertEqual(db.execute([b'GET', b'a']), b'1')
        self.assertEqual(os.path.getsize(self.path), good_size)
        self.run_commands(db, 'SET b 2')  # appends cleanly after the truncation
        aof.close()
        db, _ = self.open_db()
        self.assertEqual(db.execute([b'GET', b'b']), b'2')

    def test_rewrite_compacts_the_log(self):
        db, aof = self.open_db()
        for _ in range(500):
            self.run_commands(db, 'INCR hits')
        self.run_commands(db, 'RPUSH l ' + ' '.join(str(i) for i in range(200)), 'EXPIRE l 100')
        before = aof.size()
        db.execute([b'BGREWRITEAOF'])
        self.assertLess(aof.size(), before / 5)
        self.run_commands(db, 'SET after rewrite')
        aof.close()

        db, _ = self.open_db()
        self.assertEqual(db.execute([b'GET', b'hits']), b'500')
        self.assertEqual(db.execute([b'LLEN', b'l']), 200)
        self.assertEqual(db.execute([b'TTL', b'l']), 100)
        self.assertEqual(db.execute([b'GET', b'after']), b'rewrite')


if __name__ == '__main__':
    unittest.main()
