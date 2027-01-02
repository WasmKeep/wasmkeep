// Headers as the wire carries them: an ordered list of (name, value) pairs
// in which a name may repeat. Names compare without case. Pure: nothing here
// imports the host, so node's tests load it as is.

/** What a request or response may be given as headers: a record (a value may
 * be a list, one pair each), pairs in order, or a {@link HeaderList}. */
export type HeadersInit =
  | Record<string, string | readonly string[]>
  | ReadonlyArray<readonly [string, string]>
  | HeaderList;

/** An ordered list of header pairs; a name may repeat, and compares without
 * case. `get` is the first value, `getAll` every value in order, `append`
 * adds, `set` replaces every value. A `Set-Cookie` is never joined. */
export class HeaderList implements Iterable<[string, string]> {
  private readonly list: [string, string][];

  constructor(init?: HeadersInit) {
    this.list = pairsOf(init);
  }

  /** The first value of `name`. */
  get(name: string): string | undefined {
    const lower = name.toLowerCase();
    return this.list.find(([n]) => n.toLowerCase() === lower)?.[1];
  }

  /** Every value of `name`, in order. */
  getAll(name: string): string[] {
    const lower = name.toLowerCase();
    return this.list.filter(([n]) => n.toLowerCase() === lower).map(([, v]) => v);
  }

  has(name: string): boolean {
    return this.get(name) !== undefined;
  }

  /** Adds a value after the others. */
  append(name: string, value: string): this {
    this.list.push([name, value]);
    return this;
  }

  /** Replaces every value of `name` with `value`, at the place of its first. */
  set(name: string, value: string): this {
    const lower = name.toLowerCase();
    const at = this.list.findIndex(([n]) => n.toLowerCase() === lower);
    if (at < 0) return this.append(name, value);
    this.list[at] = [name, value];
    for (let i = this.list.length - 1; i > at; i--) {
      if (this.list[i][0].toLowerCase() === lower) this.list.splice(i, 1);
    }
    return this;
  }

  /** Removes every value of `name`. */
  delete(name: string): this {
    const lower = name.toLowerCase();
    for (let i = this.list.length - 1; i >= 0; i--) {
      if (this.list[i][0].toLowerCase() === lower) this.list.splice(i, 1);
    }
    return this;
  }

  /** Every pair, in order (a copy). */
  entries(): [string, string][] {
    const out: [string, string][] = [];
    copyPairs(out, this.list);
    return out;
  }

  get length(): number {
    return this.list.length;
  }

  [Symbol.iterator](): Iterator<[string, string]> {
    return this.entries()[Symbol.iterator]();
  }
}

/** Adds a copy of each pair of `list` to `out`, in order. */
function copyPairs(out: [string, string][], list: ReadonlyArray<readonly [string, string]>): void {
  for (let i = 0; i < list.length; i++) out.push([list[i][0], list[i][1]]);
}

/** Adds the pairs of `init` to `out`, in order (copies); a record's list
 * value is one pair per value. Names are kept as given. Plain loops over
 * indexes: an interpreter pays for each iterator and each closure. */
function addPairs(out: [string, string][], init: HeadersInit | undefined): void {
  if (init === undefined || init === null) return;
  if (init instanceof HeaderList) {
    // A subclass may have its own say of what is in it.
    copyPairs(out, init.entries());
    return;
  }
  if (Array.isArray(init)) {
    copyPairs(out, init as ReadonlyArray<readonly [string, string]>);
    return;
  }
  const record = init as Record<string, string | readonly string[]>;
  const names = Object.keys(record);
  for (let i = 0; i < names.length; i++) {
    const name = names[i];
    const value = record[name];
    if (typeof value === "string") out.push([name, value]);
    else for (const v of value) out.push([name, v]);
  }
}

/** `init` as pairs, in order (a copy); a record's list value is one pair per
 * value. Names are kept as given. */
export function pairsOf(init?: HeadersInit): [string, string][] {
  const out: [string, string][] = [];
  addPairs(out, init);
  return out;
}

/** The headers of a response (`headers`, then `more`): names in lower case, repeats kept in order,
 * and `content-type: text/plain; charset=utf-8` unless one is given. */
export function responsePairs(headers?: HeadersInit, more?: HeadersInit): [string, string][] {
  const given: [string, string][] = [];
  addPairs(given, headers);
  addPairs(given, more);
  let typed = false;
  for (let i = 0; i < given.length; i++) {
    const pair = given[i];
    if ((pair[0] = pair[0].toLowerCase()) === "content-type") typed = true;
  }
  if (!typed) given.unshift(["content-type", "text/plain; charset=utf-8"]);
  return given;
}

let decoder: TextDecoder | undefined;

/** Pairs of bytes from the host (`fields.entries()`) as pairs of text. */
export function fieldsToPairs(entries: ReadonlyArray<readonly [string, Uint8Array]>): [string, string][] {
  // One decoder for all, made at the first use: the engines' own is installed by then.
  const d = (decoder ??= new TextDecoder("utf-8", { ignoreBOM: true }));
  const out = new Array<[string, string]>(entries.length);
  for (let i = 0; i < entries.length; i++) {
    const entry = entries[i];
    out[i] = [entry[0], d.decode(entry[1])];
  }
  return out;
}

/** The record of `pairs` for the older `headers` properties: of a repeated
 * header, the first value, as {@link HeaderList.get} gives it. */
export function firstValues(pairs: ReadonlyArray<readonly [string, string]>): Record<string, string> {
  const first: Record<string, string> = {};
  for (let i = 0; i < pairs.length; i++) {
    const name = pairs[i][0];
    if (Object.hasOwn(first, name)) continue;
    // An own field whatever the name: `__proto__` would reach the prototype's setter.
    if (name === "__proto__") Object.defineProperty(first, name, { value: pairs[i][1], writable: true, enumerable: true, configurable: true });
    else first[name] = pairs[i][1];
  }
  return first;
}
