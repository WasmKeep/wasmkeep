"""The sealed file of ADR 0063, section 2, made again from its text alone.

It shares no code with crates/wasmkeep-server/src/sealed/file.rs. The cipher
and the key derivation are those written in test_sealed_object.py from their
standards. The contents are given by a rule, or the known files would be
megabytes of text.
"""
import sys
import os
import hashlib
import hmac
from pathlib import Path
import unittest

# CI runs it isolated (`-I`), without the folder of the script.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import test_sealed_object as primitives  # noqa: E402

KNOWN = Path(__file__).resolve().parent.parent / 'crates/wasmkeep-server/src/sealed_known_files.txt'
CHUNK = 65536


def content(size):
    """Byte `i` is the lowest of i * 31 + (i // 256) * 7 + 5: no two chunks are alike."""
    return bytes((i * 31 + (i >> 8) * 7 + (i >> 16) * 3 + 5) & 0xff for i in range(size))


def associated(known, header):
    return b''.join(
        len(field).to_bytes(4, 'big') + field
        for field in (b'wasmkeep-sealed 2', known['tenant'].encode(), known['app'].encode(),
                      known['key'].encode(), header))


def details(known):
    """The content type, then zeros; or what a later version may put there."""
    kind = known['type'].encode()
    if 'details' in known:
        return bytes.fromhex(known['details'])
    text = len(kind).to_bytes(2, 'big') + kind
    return text + bytes(-len(text) % 64)


def header(known, salt):
    return (b'WKSEAL\x00\x02' + int(known['number']).to_bytes(8, 'big')
            + bytes.fromhex(known['id']) + salt + int(known['size']).to_bytes(8, 'big')
            + len(details(known)).to_bytes(2, 'big'))


def made_salt(known, plain):
    """The salt a writer makes: no part of the format, pinned as for state."""
    key = primitives.hkdf_sha256(bytes.fromhex(known['data-key']), b'wasmkeep-state',
                                 b'wasmkeep-state salt 1')
    fields = (bytes.fromhex(known['random']), associated(known, header(known, bytes(32))),
              details(known), hashlib.sha256(plain).digest())
    data = b''.join(len(field).to_bytes(8, 'big') + field for field in fields)
    return hmac.digest(key, data, hashlib.sha256)


def seal(known, aead):
    plain = content(int(known['size']))
    salt = made_salt(known, plain) if 'random' in known else bytes.fromhex(known['salt'])
    key = primitives.hkdf_sha256(bytes.fromhex(known['data-key']), salt, b'wasmkeep-file object 2')
    head = header(known, salt)
    bound = associated(known, head)
    out = [head, aead(key, (1).to_bytes(4, 'big') + bytes(8), details(known), bound)]
    for number, at in enumerate(range(0, len(plain), CHUNK)):
        out.append(aead(key, number.to_bytes(12, 'big'), plain[at:at + CHUNK], bound))
    return b''.join(out)


class Refused(Exception):
    pass


def open_(known, made, aead, oldest=0):
    """The content type and the file, from the object alone: what a reader does."""
    if made[:7] != b'WKSEAL\x00' or made[7:8] != b'\x02' or len(made) < 74:
        raise Refused('not of this form')
    number, size = (int.from_bytes(made[a:a + 8], 'big') for a in (8, 64))
    if number < oldest:
        raise Refused('a number that is not taken any more')
    if made[8:32] != int(known['number']).to_bytes(8, 'big') + bytes.fromhex(known['id']):
        raise Refused('another key')
    begins = 74 + int.from_bytes(made[72:74], 'big') + 16
    if size > 1 << 48 or len(made) != begins + size + -(-size // CHUNK) * 16:
        raise Refused('another length')
    key = primitives.hkdf_sha256(bytes.fromhex(known['data-key']), made[32:64],
                                 b'wasmkeep-file object 2')
    bound = associated(known, made[:74])

    def part(nonce, sealed):
        # A cipher in counter mode: to encrypt is to decrypt. The tag is of the ciphertext,
        # so it is made again from the text.
        text = aead(key, nonce, sealed[:-16], bound)[:-16]
        if aead(key, nonce, text, bound) != sealed:
            raise Refused('a tag that is not right')
        return text

    said = part((1).to_bytes(4, 'big') + bytes(8), made[74:begins])
    kind = said[2:2 + int.from_bytes(said[:2], 'big')].decode()
    step = CHUNK + 16
    return kind, b''.join(part(n.to_bytes(12, 'big'), made[at:at + step])
                          for n, at in enumerate(range(begins, len(made), step)))


def check(case, known, aead):
    made = seal(known, aead)
    case.assertEqual(len(made), int(known['length']))
    if 'sealed' in known:
        case.assertEqual(made.hex(), known['sealed'])
    case.assertEqual(hashlib.sha256(made).hexdigest(), known['sha256'])
    case.assertEqual(open_(known, made, aead), (known['type'], content(int(known['size']))))


def faults(known, aead):
    """Objects that were tampered with, each with what was done."""
    size = 2 * CHUNK + 9
    of = dict(known, size=str(size), type='a/b')
    made, older = seal(of, aead), seal(dict(of, salt='77' * 32), aead)
    another = seal(dict(of, key=known['key'] + 'x'), aead)
    head, step = 74 + 64 + 16, CHUNK + 16
    one, two, three = made[head:head + step], made[head + step:head + 2 * step], made[-25:]
    flip = lambda at: made[:at] + bytes([made[at] ^ 1]) + made[at + 1:]
    return of, made, {
        'moved': made[:head] + two + one + three,
        'doubled': made[:head] + one + one + three,
        'left out': made[:head] + one + three,
        'cut': made[:-1],
        'longer': made + b'x',
        'a chunk of an older version': made[:head] + older[head:head + step] + two + three,
        'the header of an older version': older[:head] + made[head:],
        'another file': another,
        'a chunk of another file': made[:head] + another[head:head + step] + two + three,
        **{f'byte {at}': flip(at) for at in (0, 7, 8, 16, 32, 64, 71, 72, 74, head - 1, head,
                                             head + step - 1, len(made) - 1)},
    }


class SealedFile(unittest.TestCase):
    def test_the_known_files_are_these_bytes(self):
        files = known_files()
        self.assertEqual(len(files), 8)
        for known in files:
            with self.subTest(key=known['key']):
                check(self, known, primitives.aes_256_gcm)

    def aesgcm(self):
        try:
            from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        except ImportError:
            self.skipTest('the package `cryptography` is not installed')
        return lambda key, *rest: AESGCM(key).encrypt(*rest)

    def test_the_known_files_with_the_cryptography_package(self):
        aead = self.aesgcm()
        for known in known_files():
            with self.subTest(key=known['key']):
                check(self, known, aead)

    def test_what_was_tampered_with_does_not_open(self):
        aead = self.aesgcm()
        known, made, changed = faults(known_files()[0], aead)
        self.assertEqual(open_(known, made, aead)[0], 'a/b')
        for what, object_ in changed.items():
            with self.subTest(what=what), self.assertRaises(Refused):
                open_(known, object_, aead)
        with self.assertRaises(Refused):
            open_(known, made, aead, oldest=int(known['number']) + 1)


def known_files():
    return primitives.known_objects(KNOWN, 'utf-8')


if __name__ == '__main__':
    unittest.main()
