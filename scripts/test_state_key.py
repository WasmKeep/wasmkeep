"""The wrapped data key and `current` of ADR 0051, section 2, made again from its text alone.

As scripts/test_sealed_object.py does for the sealed object, with the same
AES-256-GCM and HKDF, written there in plain Python and checked against
published vectors: nothing here is shared with the implementation in Rust
(crates/wasmkeep-server/src/state_keys.rs).
"""
import hashlib
import hmac
from pathlib import Path
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_sealed_object import ROOT, aes_256_gcm, hkdf_sha256, known_objects  # noqa: E402

KNOWN = ROOT / 'crates/wasmkeep-server/src/state_key_known_objects.txt'
FORMAT = 'wasmkeep-state-key 1'


def fields(*texts):
    return b''.join(len(t.encode()).to_bytes(4, 'big') + t.encode() for t in texts)


def secrets_key_id(key):
    return hashlib.sha256(b'wasmkeep-secrets-key-id' + key).hexdigest()[:16]


def wrap(known, aead):
    """The object's name after `state-keys/`, and its bytes."""
    secrets_key = bytes.fromhex(known['secrets-key'])
    key_id = secrets_key_id(secrets_key)
    number = format(int(known['number']), '016x')
    place = (known['prefix'], known['tenant'], known['app'])
    key = hkdf_sha256(secrets_key, b'wasmkeep-state-key', fields(FORMAT, *place))
    created = int(known['created']).to_bytes(8, 'big')
    plain = bytes.fromhex(known['data-key'] + known['id']) + created
    sealed = aead(key, bytes.fromhex(known['nonce']), plain,
                  fields(FORMAT, *place, number, key_id))
    lines = (FORMAT, key_id, known['nonce'], sealed.hex())
    return f'{number}.{key_id}', ''.join(line + '\n' for line in lines).encode()


def current(known):
    """The line of `state-keys/current`, without its newline."""
    number, oldest = (format(int(known[k]), '016x') for k in ('number', 'oldest'))
    line = f"{number} {oldest} {known['use']}"
    label = 'wasmkeep-state current 1'
    key = hkdf_sha256(bytes.fromhex(known['data-key']), b'wasmkeep-state', label.encode())
    place = (known['prefix'], known['tenant'], known['app'])
    return f"{line} {hmac.digest(key, fields(label, *place, line), hashlib.sha256).hex()}"


class WrappedKey(unittest.TestCase):
    def check(self, aead):
        objects = known_objects(KNOWN)
        self.assertEqual(len(objects), 2)
        for known in objects:
            with self.subTest(name=known['name']):
                name, wrapped = wrap(known, aead)
                self.assertEqual((name, wrapped.hex()), (known['name'], known['object']))

    def test_the_known_copies_are_these_bytes(self):
        self.check(aes_256_gcm)

    def test_the_known_currents_are_these_lines(self):
        for known in known_objects(KNOWN):
            with self.subTest(name=known['name']):
                self.assertEqual(current(known), known['current'])

    def test_the_known_copies_with_the_cryptography_package(self):
        try:
            from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        except ImportError:
            self.skipTest('the package `cryptography` is not installed')
        self.check(lambda key, *rest: AESGCM(key).encrypt(*rest))


if __name__ == '__main__':
    unittest.main()
