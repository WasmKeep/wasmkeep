// The parts of node's test runner the tests use (no @types/node needed).
declare module "node:test" {
  export function test(name: string, fn: () => void): void;
  export function test(name: string, options: { skip?: string | boolean }, fn: () => Promise<void>): void;
}
declare module "node:assert/strict" {
  const assert: {
    (value: unknown, message?: string): asserts value;
    equal(actual: unknown, expected: unknown, message?: string): void;
    deepEqual(actual: unknown, expected: unknown, message?: string): void;
    doesNotThrow(fn: () => unknown, message?: string): void;
    fail(message?: string): never;
    rejects(what: Promise<unknown>, expected?: RegExp | (new () => Error)): Promise<void>;
    throws(fn: () => unknown, expected?: object | ((e: unknown) => boolean), message?: string): void;
  };
  export default assert;
}

declare module "node:fs" { export function readFileSync(path:string,encoding:"utf8"):string; }
declare module "node:sqlite" {
 export class DatabaseSync {
  constructor(path:string);
  exec(sql:string):void;
  close():void;
  prepare(sql:string):{run(...params:unknown[]):{changes:number|bigint};all(...params:unknown[]):Record<string,unknown>[];setReadBigInts(enabled:boolean):void;columns():{name:string}[]};
 }
}
declare module "node:fs" {
 export function mkdtempSync(prefix:string):string;
 export function rmSync(path:string,options:{recursive:boolean;force:boolean}):void;
 export function chmodSync(path:string,mode:number):void;
 export function mkdirSync(path:string):void;
 export function readdirSync(path:string):string[];
 export function writeFileSync(path:string,data:string):void;
 export function existsSync(path:string):boolean;
}
declare module "node:os" {export function tmpdir():string;}
declare module "node:child_process" {
  export function execFileSync(
    file: string,
    args: string[],
    options: { stdio?: unknown; encoding?: "utf8" },
  ): string;
  export function spawnSync(
    file: string,
    args: string[],
    options: { stdio?: unknown; env?: Record<string, string | undefined> },
  ): { status: number | null };
  export function spawn(
    file: string,
    args: string[],
    options: { stdio?: unknown; env?: Record<string, string | undefined> },
  ): {
    pid?: number;
    kill(signal?: string): boolean;
    on(event: "exit", listener: (code: number | null, signal: string | null) => void): void;
  };
}
declare module "node:path" {
  export function join(...parts: string[]): string;
}
declare const process: {
  cwd(): string;
  execPath: string;
  env: Record<string, string | undefined>;
  kill(pid: number, signal?: string): void;
  on(event: "exit", then: () => void): unknown;
};
