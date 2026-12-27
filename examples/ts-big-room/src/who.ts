/** Who asks: the name that the page put into a cookie, or `?name=` for a program. A name is a
 * label here, not an account: check a session instead. `undefined`: nobody yet. */
export function named(path: string, cookies: string): string | undefined {
  const of = (list: string, between: string) => list.split(between).map(pair => pair.trim().split('=')).find(([key]) => key === 'name')?.[1];
  const name = of(path.split('?')[1] ?? '', '&') ?? of(cookies, ';');
  return name && /^[a-zA-Z0-9_-]{1,24}$/.test(name) ? name : undefined;
}
/** What everybody reads for a text that `name` sent; `undefined` refuses it. */
export const line = (text: string, name: string) => text.trim() && text.length <= 2000 ? `${name}: ${text}` : undefined;
