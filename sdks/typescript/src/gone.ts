/** Names that a release took away. Code in TypeScript finds out from the compiler: each has
 * the type `never`. A build without that check, and a call at run time, get the words here. */
export function gone(name: string, release: string, instead: string): never {
    return function () { throw new Error(`${name} went in ${release}: ${instead}`); } as never;
}
/** The same for several names of one kind, `what`, taken apart: `const [a, b] = goneAll(...)`. */
export function goneAll(what: string, release: string, instead: string): Iterable<never> {
    return { *[Symbol.iterator]() { for (;;) yield gone(what, release, instead); } };
}
