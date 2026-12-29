"""The sealed object of ADR 0051, section 3, made again from its text alone.

An implementation that shares no code with the one in Rust
(crates/wasmkeep-server/src/sealed.rs): HKDF from Python's hmac, and
AES-256-GCM written here from FIPS 197 and NIST SP 800-38D, so that it needs
no package and is never skipped. It is slow and not constant-time: for the
known objects only. Where Python's `cryptography` is installed, the same
objects are made with that too.
"""
import hashlib
import hmac
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parent.parent
KNOWN = ROOT / 'crates/wasmkeep-server/src/sealed_known_objects.txt'


def known_objects(path=KNOWN, spelled='ascii'):
    """Each object's fields; the objects are separated by blank lines."""
    blocks = []
    for block in path.read_text(spelled).split('\n\n'):
        lines = [line for line in block.splitlines() if line and not line.startswith('#')]
        if lines:
            blocks.append(dict(line.split(' ', 1) for line in lines))
    return blocks


def times2(a):
    return (a << 1) ^ (0x11b if a & 0x80 else 0)


def times(a, b):
    out = 0
    while b:
        if b & 1:
            out ^= a
        a, b = times2(a), b >> 1
    return out


def sbox():
    box = []
    for a in range(256):
        inverse = next((b for b in range(256) if times(a, b) == 1), 0)
        out = 0x63
        for turn in range(5):
            out ^= (inverse << turn | inverse >> (8 - turn)) & 0xff
        box.append(out)
    return box


SBOX = sbox()


def expand_key(key):
    words = [key[i:i + 4] for i in range(0, 32, 4)]
    rcon = 1
    for i in range(8, 60):
        word = words[-1]
        if i % 8 == 0:
            word = bytes(SBOX[b] for b in word[1:] + word[:1])
            word = bytes([word[0] ^ rcon]) + word[1:]
            rcon = times2(rcon)
        elif i % 8 == 4:
            word = bytes(SBOX[b] for b in word)
        words.append(xor(words[-8], word))
    return [b''.join(words[i:i + 4]) for i in range(0, 60, 4)]


def xor(a, b):
    return bytes(x ^ y for x, y in zip(a, b))


def aes256(round_keys, block):
    state = xor(block, round_keys[0])
    for number, round_key in enumerate(round_keys[1:], 1):
        # SubBytes and ShiftRows.
        state = [SBOX[state[(i + 4 * (i % 4)) % 16]] for i in range(16)]
        if number < 14:
            mixed = []
            for column in range(0, 16, 4):
                a = state[column:column + 4]
                mixed += [times2(a[i]) ^ times2(a[(i + 1) % 4]) ^ a[(i + 1) % 4]
                          ^ a[(i + 2) % 4] ^ a[(i + 3) % 4] for i in range(4)]
            state = mixed
        state = xor(state, round_key)
    return state


def ghash(h, data):
    h, out = int.from_bytes(h, 'big'), 0
    for i in range(0, len(data), 16):
        x = out ^ int.from_bytes(data[i:i + 16], 'big')
        v, out = h, 0
        for bit in range(127, -1, -1):
            if x >> bit & 1:
                out ^= v
            v = v >> 1 ^ (0xe1 << 120 if v & 1 else 0)
    return out.to_bytes(16, 'big')


def aes_256_gcm(key, nonce, plain, associated):
    """The ciphertext, then the 16-byte tag."""
    keys = expand_key(key)

    def stream(counter):
        return aes256(keys, nonce + counter.to_bytes(4, 'big'))

    cipher = b''.join(xor(plain[i:i + 16], stream(2 + i // 16))
                      for i in range(0, len(plain), 16))
    padded = b''.join(part + bytes(-len(part) % 16) for part in (associated, cipher))
    lengths = (8 * len(associated)).to_bytes(8, 'big') + (8 * len(cipher)).to_bytes(8, 'big')
    tag = xor(ghash(aes256(keys, bytes(16)), padded + lengths), stream(1))
    return cipher + tag


def hkdf_sha256(secret, salt, info):
    """RFC 5869, for the 32 bytes of one key: one block of output."""
    extracted = hmac.digest(salt, secret, hashlib.sha256)
    return hmac.digest(extracted, info + b'\x01', hashlib.sha256)


def salt(known, associated):
    """The salt a writer makes. The opener reads it, so it is no part of the
    format; it is pinned because nothing would show that it had changed."""
    key = hkdf_sha256(bytes.fromhex(known['data-key']), b'wasmkeep-state', b'wasmkeep-state salt 1')
    fields = (bytes.fromhex(known['random']), associated, bytes.fromhex(known['ltx']))
    data = b''.join(len(field).to_bytes(8, 'big') + field for field in fields)
    return hmac.digest(key, data, hashlib.sha256)


def seal(known, aead):
    number = int(known['number']).to_bytes(8, 'big')
    key_id = bytes.fromhex(known['id'])
    associated = b''.join(
        len(field).to_bytes(4, 'big') + field
        for field in (b'wasmkeep-sealed 1', known['tenant'].encode(), known['app'].encode(),
                      known['key'].encode(), number, key_id))
    used = salt(known, associated) if 'random' in known else bytes.fromhex(known['salt'])
    key = hkdf_sha256(bytes.fromhex(known['data-key']), used, b'wasmkeep-state object 1')
    header = b'WKSEAL\x00\x01' + number + key_id + used
    return header + aead(key, bytes(12), bytes.fromhex(known['ltx']), associated)


class SealedObject(unittest.TestCase):
    def test_the_known_objects_are_these_bytes(self):
        objects = known_objects()
        self.assertEqual(len(objects), 4)
        for known in objects:
            with self.subTest(key=known['key']):
                self.assertEqual(seal(known, aes_256_gcm).hex(), known['sealed'])

    def test_the_known_objects_with_the_cryptography_package(self):
        try:
            from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        except ImportError:
            self.skipTest('the package `cryptography` is not installed')
        for known in known_objects():
            with self.subTest(key=known['key']):
                sealed = seal(known, lambda key, *rest: AESGCM(key).encrypt(*rest))
                self.assertEqual(sealed.hex(), known['sealed'])

    def test_the_primitives_against_published_vectors(self):
        # The GCM specification's test cases 13 and 14.
        self.assertEqual(aes_256_gcm(bytes(32), bytes(12), b'', b'').hex(),
                         '530f8afbc74536b9a963b4f1c4cb738b')
        self.assertEqual(aes_256_gcm(bytes(32), bytes(12), bytes(16), b'').hex(),
                         'cea7403d4d606b6e074ec5d3baf39d18d0d1c8a799996bf0265b98b5d48ab919')
        # RFC 5869, test case 1, its first 32 bytes.
        self.assertEqual(hkdf_sha256(b'\x0b' * 22, bytes(range(13)), bytes(range(0xf0, 0xfa))).hex(),
                         '3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf')


if __name__ == '__main__':
    unittest.main()
