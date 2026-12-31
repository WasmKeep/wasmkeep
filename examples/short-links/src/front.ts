// The front: it redirects visitors, and lets who has the token make links. The page is a file
// (public/index.html), which the node serves.
import { actors, defineFront, env, host, json, scheme, unavailable, type ActorRequest } from "@wasmkeep/sdk/front";

const SLUG = /^[a-z0-9][a-z0-9-]{2,31}$/;
const RESERVED = ["actor", "api", "index"];

/** The token, compared in a time that does not tell how much of it was right. */
function allowed(req: ActorRequest): boolean {
  const token = env.get("LINKS_TOKEN") ?? "";
  const given = (req.fields?.get("authorization") ?? "").replace(/^Bearer /, "");
  if (token.length < 32 || given.length !== token.length) return false;
  let different = 0;
  for (let i = 0; i < token.length; i++) different |= token.charCodeAt(i) ^ given.charCodeAt(i);
  return different === 0;
}

/** Seven letters and digits, without those that look alike: 32^7 is 34 billion names. */
const randomSlug = () => Array.from(crypto.getRandomValues(new Uint8Array(7)), (b) => "abcdefghijkmnpqrstuvwxyz23456789"[b & 31]).join("");

function make(req: ActorRequest) {
  const body = req.text(5000);
  if (body === undefined) return json({ error: "too long" }, 413);
  let input;
  try {
    input = JSON.parse(body);
  } catch {
    return json({ error: "the body must be JSON" }, 400);
  }
  const slug = input?.slug || randomSlug();
  if (typeof slug !== "string" || !SLUG.test(slug) || RESERVED.includes(slug)) {
    return json({ error: "a short name is 3 to 32 of a-z, 0-9 and -" }, 400);
  }
  const answer = actors.call(`link/${slug}`, { method: "PUT", path: "/", body: JSON.stringify({ url: input?.url, seconds: input?.seconds }) });
  const said = JSON.parse(answer.text());
  return answer.status === 200 ? json({ short: `${scheme(req)}://${host(req)}/${slug}`, slug, ...said }, 201) : json(said, answer.status);
}

export default defineFront({
  fetch(req) {
    const path = req.path.split("?")[0];
    try {
      if (path.startsWith("/api/")) {
        if (!allowed(req)) return json({ error: "send Authorization: Bearer <LINKS_TOKEN>" }, 401);
        if (path === "/api/links" && req.method === "POST") return make(req);
        const slug = path.slice("/api/links/".length);
        if (!path.startsWith("/api/links/") || !SLUG.test(slug)) return json({ error: "not found" }, 404);
        if (req.method !== "GET" && req.method !== "DELETE") return json({ error: "use GET or DELETE" }, 405);
        const answer = actors.call(`link/${slug}`, { method: req.method, path: "/" });
        return json(JSON.parse(answer.text()), answer.status);
      }
      if (req.method !== "GET" && req.method !== "HEAD") return { status: 405, body: "use GET\n" };
      const slug = path.slice(1).toLowerCase();
      const answer = SLUG.test(slug) ? actors.call(`link/${slug}`, { method: req.method === "GET" ? "POST" : "HEAD", path: "/visit" }) : undefined;
      const url = answer?.status === 200 ? answer.fields.get("location") : undefined;
      // `no-store`: a browser asks again each time, so each click counts, and an end is an end.
      if (url) return { status: 302, headers: { location: url, "cache-control": "no-store" } };
      return { status: 404, headers: { "cache-control": "no-store" }, body: "This link does not exist, or it has ended.\n" };
    } catch (e) {
      console.error(path, e);
      return unavailable(e);
    }
  },
});
