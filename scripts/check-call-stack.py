#!/usr/bin/env python3
"""Checks that a component's call stack lies below its static data.

    python3 -I scripts/check-call-stack.py COMPONENT.wasm...

clang's, lld's and Zig's code keeps local arrays and structs on a stack in
linear memory, which grows down. Below the data (wasm-ld --stack-first), one
that overflows leaves the memory and traps. Above it, the default of wasi-sdk 29's
lld (21; not of lld 23), it runs over the actor's own static data, without an
error. For components linked by wasm-ld or Zig: it
reads the first mutable global of the main module, their stack pointer.
"""
import re
import subprocess
import sys


def layout(text):
    """(stack pointer at the start, lowest static data) of the main module."""
    modules = text.split('\n  (core module ')
    main = modules[1] if len(modules) > 1 else text
    pointer = re.search(r'\(global (?:\$\S+ )?\(;\d+;\) \(mut i32\) i32\.const (\d+)\)', main)
    data = re.findall(r'\(data (?:\$\S+ )?\(;\d+;\) \(i32\.const (\d+)\)', main)
    return int(pointer[1]) if pointer else None, min(map(int, data)) if data else None


def verdict(pointer, data):
    """What is wrong, or None."""
    if pointer is None or data is None:
        return 'no stack pointer or no static data found: not a module this check can read'
    if pointer > data:
        return (f'the call stack starts at {pointer}, above static data at {data}: an overflow would '
                'damage it. Link with -Wl,--stack-first -Wl,-z,stack-size=1048576')
    return None


def main(paths):
    if not paths:
        sys.exit('usage: scripts/check-call-stack.py COMPONENT.wasm...')
    failed = False
    for path in paths:
        text = subprocess.run(['wasm-tools', 'print', path], check=True, capture_output=True, text=True).stdout
        problem = verdict(*layout(text))
        if problem:
            failed = True
            print(f'{path}: {problem}', file=sys.stderr)
    if failed:
        sys.exit(1)
    print(f'{len(paths)} components keep their call stack below their data')


if __name__ == '__main__':
    main(sys.argv[1:])
