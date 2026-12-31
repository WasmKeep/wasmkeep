// The front: it makes polls, knows a visitor again by a cookie, and hands the live sockets to
// the poll. The page is a file (public/index.html), which the node serves.
import { actors, defineFront, handOff, isWebSocket, json, scheme, unavailable, type ActorRequest } from "@wasmkeep/sdk/front";

/** The visitor's cookie: 128 random bits, or nothing. It says who votes, not who they are. */
const voterOf = (req: ActorRequest) => /(?:^|;\s*)voter=([0-9a-f-]{36})(?:;|$)/.exec(req.fields?.get("cookie") ?? "")?.[1];

const poll = (id: string, method: string, path: string, body?: string) => {
  const answer = actors.call(`poll/${id}`, { method, path, body });
  return { status: answer.status, headers: { "content-type": "application/json", "cache-control": "no-store" }, body: answer.body };
};

export default defineFront({
  fetch(req) {
    const [, id, action] = /^\/api\/polls(?:\/([0-9a-f]{16})(\/vote|\/live)?)?$/.exec(req.path) ?? [];
    try {
      if (req.path === "/api/polls") {
        if (req.method !== "POST") return json({ error: "use POST" }, 405);
        const body = req.text(5000);
        if (body === undefined) return json({ error: "too long" }, 413);
        // A name that nobody can guess, and an actor of its own.
        return poll(crypto.randomUUID().replace(/-/g, "").slice(-16), "POST", "/", body);
      }
      if (!id) return json({ error: "not found" }, 404);
      if (action === "/live") return isWebSocket(req) ? handOff("poll", id, "/") : json({ error: "open a WebSocket" }, 426);

      const voter = voterOf(req);
      if (action === "/vote") {
        if (req.method !== "POST") return json({ error: "use POST" }, 405);
        // Without a cookie, a vote whose answer is lost and that is sent again would count twice.
        if (!voter) return json({ error: "open the poll first: it sets the cookie that a vote needs" }, 401);
        const body = req.text(100);
        return body === undefined ? json({ error: "too long" }, 413) : poll(id, "POST", `/vote/${voter}`, body);
      }
      if (req.method !== "GET") return json({ error: "use GET" }, 405);
      const answer = poll(id, "GET", `/${voter ?? ""}`);
      if (voter || answer.status !== 200) return answer;
      const secure = scheme(req) === "https" ? "; Secure" : "";
      const cookie = `voter=${crypto.randomUUID()}; Path=/; Max-Age=31536000; HttpOnly; SameSite=Lax${secure}`;
      return { ...answer, headers: { ...answer.headers, "set-cookie": cookie } };
    } catch (e) {
      console.error(`poll/${id}:`, e);
      return unavailable(e);
    }
  },
});
