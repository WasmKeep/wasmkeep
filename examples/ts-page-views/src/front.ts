import { aggregate, defineFront, env, type ActorRequest, type ActorResponse } from '@wasmkeep/sdk/front';
import { page } from './assets';

const html = { 'content-type': 'text/html; charset=utf-8' };
const json = { 'content-type': 'application/json', 'cache-control': 'max-age=1' };
/** The number of leaves a hit is spread over: `LEAVES` in the front's environment, 8 by default. */
function leaves(): number {
  const n = Number(env.get('LEAVES') ?? '8');
  return Number.isInteger(n) && n >= 1 && n <= 4096 ? n : 8;
}
const tree = () => new aggregate.Client('views', { route: { leaves: leaves() } });
/** Any key that spreads the callers: the first X-Forwarded-For value when a proxy sets one, else a random one. Where a hit lands decides only how evenly the leaves are loaded. */
function spread(req: ActorRequest): string {
  const forwarded = req.headers['x-forwarded-for']?.split(',')[0].trim();
  return forwarded || Math.random().toString(36).slice(2);
}
function refuse(e: unknown): ActorResponse {
  if (e instanceof aggregate.AggregateError && e.kind === 'conflict') return { status: 409, body: 'the tree has more leaves than LEAVES\n' };
  // A full leaf or an unreachable one: try again shortly.
  if (e instanceof aggregate.AggregateError && (e.kind === 'full' || e.kind === 'call')) return { status: 503, headers: { 'retry-after': '1' }, body: 'unavailable, retry\n' };
  console.error(String(e));
  return { status: 500, body: 'internal error\n' };
}

export default defineFront({ fetch(req) {
  const path = req.path.split('?')[0];
  if (path === '/') return req.method === 'GET' ? { headers: html, body: page } : { status: 405 };
  try {
    const hit = /^\/hit\/([a-z0-9_-]{1,64})$/.exec(path);
    if (hit) {
      if (req.method !== 'POST') return { status: 405 };
      tree().add(spread(req), [['total', 1n], [`page:${hit[1]}`, 1n]]);
      return { status: 204 };
    }
    if (path === '/counts') {
      if (req.method !== 'GET') return { status: 405 };
      // `?after=<page>` pages through the series: up to 100 pages after that one.
      const after = /[?&]after=([a-z0-9_-]{1,64})(&|$)/.exec(req.path)?.[1];
      const views = tree(), [total, paid] = views.read(['total', 'paid']), { entries, more } = views.list('page:', after === undefined ? undefined : `page:${after}`, 100);
      // Counts are the root's, a few seconds late by design (`flushEveryMs` at each level).
      return { headers: json, body: JSON.stringify({ total: Number(total?.count ?? 0n), paid: Number(paid?.count ?? 0n), more, pages: entries.map(([series, t]) => ({ page: series.slice('page:'.length), views: Number(t.count) })) }) };
    }
    const one = /^\/count\/([a-z0-9_-]{1,64})$/.exec(path);
    if (one) {
      if (req.method !== 'GET') return { status: 405 };
      const [t] = tree().read([`page:${one[1]}`]);
      return { headers: json, body: JSON.stringify({ page: one[1], views: Number(t?.count ?? 0n) }) };
    }
    if (path === '/stats') {
      if (req.method !== 'GET') return { status: 405 };
      // The root's own counters (`gaps` should stay 0), as numbers.
      const stats = tree().stats();
      return { headers: json, body: JSON.stringify(Object.fromEntries(Object.entries(stats).map(([k, v]) => [k, Number(v)]))) };
    }
    if (path === '/paid') {
      if (req.method !== 'POST') return { status: 405 };
      // A durable add: answered once the leaf has it in the bucket, so a node that dies after the answer loses nothing.
      tree().addDurable(spread(req), [['paid', 1n]]);
      return { status: 204 };
    }
    if (path === '/setup') {
      if (req.method !== 'POST') return { status: 405 };
      tree().setup(leaves());
      return { status: 204 };
    }
    return { status: 404 };
  } catch (e) {
    return refuse(e);
  }
} });
