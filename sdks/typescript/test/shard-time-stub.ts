let sleep: (ms: number) => void = () => { throw new Error('install a virtual clock before waiting'); };
let random = 1n;
export function installSleep(f: (ms: number) => void): void { sleep = f; }
export function subscribeDuration(ns: bigint) { return { block() { sleep(Number(ns / 1000000n)); }, [Symbol.dispose]() { } }; }
export function getRandomU64(): bigint { random = BigInt.asUintN(64, random * 6364136223846793005n + 1n); return random; }
export function getRandomBytes(n: bigint): Uint8Array { return Uint8Array.from({ length: Number(n) }, () => Number(getRandomU64() & 255n)); }
