import unittest

from tinykv.resp import ProtocolError, RespError, SimpleString, encode, parse


class ParseTest(unittest.TestCase):
    def test_array_of_bulk_strings(self):
        buf = bytearray(b'*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n')
        self.assertEqual(parse(buf), ([b'GET', b'foo'], len(buf)))

    def test_incomplete_input_needs_more_data(self):
        full = b'*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n'
        for cut in range(1, len(full)):
            with self.subTest(cut=cut):
                self.assertEqual(parse(bytearray(full[:cut])), (None, 0))

    def test_pipelined_commands_parse_one_at_a_time(self):
        buf = bytearray(b'*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n')
        args, consumed = parse(buf)
        self.assertEqual(args, [b'PING'])
        del buf[:consumed]
        self.assertEqual(parse(buf), ([b'PING'], len(buf)))

    def test_binary_safe_values(self):
        value = b'a\r\nb\x00c'
        buf = bytearray(encode([b'SET', b'k', value]))
        self.assertEqual(parse(buf)[0], [b'SET', b'k', value])

    def test_inline_command(self):
        self.assertEqual(parse(bytearray(b'SET  key value\r\n')), ([b'SET', b'key', b'value'], 16))

    def test_invalid_input_raises(self):
        for bad in (b'*x\r\n', b'*1\r\n:5\r\n', b'*1\r\n$3\r\nabcd\r\n', b'*1\r\n$-5\r\n'):
            with self.subTest(bad=bad), self.assertRaises(ProtocolError):
                parse(bytearray(bad))


class EncodeTest(unittest.TestCase):
    def test_reply_types(self):
        self.assertEqual(encode(SimpleString('OK')), b'+OK\r\n')
        self.assertEqual(encode(RespError('ERR nope')), b'-ERR nope\r\n')
        self.assertEqual(encode(42), b':42\r\n')
        self.assertEqual(encode(b'hi'), b'$2\r\nhi\r\n')
        self.assertEqual(encode(None), b'$-1\r\n')
        self.assertEqual(encode([b'a', None, 1]), b'*3\r\n$1\r\na\r\n$-1\r\n:1\r\n')
        self.assertEqual(encode([]), b'*0\r\n')


if __name__ == '__main__':
    unittest.main()
