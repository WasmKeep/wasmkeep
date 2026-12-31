// The front: it takes what visitors send, and lets the owner in. The pages are files in
// public/, which the node serves.
import { actors, defineFront, env, unavailable, type ActorRequest } from "@wasmkeep/sdk/front";

/** The forms there are. Each has its own actor, so a name that is not here creates nothing. */
const FORMS = ["contact"];
const MAX_BODY = 20_000;

/** The fields of a submitted HTML form (`a=1&b=two+words`), or undefined if it is broken. */
function fields(body: string): Record<string, string> | undefined {
  const found: Record<string, string> = {};
  try {
    for (const pair of body.split("&")) {
      const [name, value = ""] = pair.split("=").map((s) => decodeURIComponent(s.replace(/\+/g, " ")));
      found[name] = value;
    }
  } catch {
    return undefined;
  }
  return found;
}

/** The owner's token, compared in a time that does not tell how much of it was right. */
function isOwner(req: ActorRequest): boolean {
  const token = env.get("OWNER_TOKEN") ?? "";
  const given = (req.fields?.get("authorization") ?? "").replace(/^Bearer /, "");
  if (token.length < 32 || given.length !== token.length) return false;
  let different = 0;
  for (let i = 0; i < token.length; i++) different |= token.charCodeAt(i) ^ given.charCodeAt(i);
  return different === 0;
}

function send(form: string, req: ActorRequest) {
  const body = req.text(MAX_BODY);
  if (body === undefined) return { status: 413, body: "The message is too long.\n" };
  const sent = fields(body);
  if (!sent) return { status: 400, body: "The form could not be read.\n" };
  const thanks = { status: 303, headers: { location: "/thanks" } };
  // The honeypot: people do not see this field, and programs fill in everything. They are
  // thanked too, so that they learn nothing.
  if (sent.website) return thanks;
  const { name = "", email = "", message = "" } = sent;
  const answer = actors.call(`form/${form}`, { method: "POST", path: "/", body: JSON.stringify({ name, email, message }) });
  return answer.status === 201 ? thanks : { status: answer.status, body: answer.body };
}

export default defineFront({
  fetch(req) {
    const [, area, form, id] = /^\/(f|messages)\/([a-z0-9-]+)(\/\d{1,15})?$/.exec(req.path) ?? [];
    if (!FORMS.includes(form)) return { status: 404, body: "not found\n" };
    try {
      if (area === "f") return req.method === "POST" && !id ? send(form, req) : { status: 405, body: "use POST\n" };
      if (!isOwner(req)) return { status: 401, headers: { "www-authenticate": "Bearer" }, body: "send Authorization: Bearer <OWNER_TOKEN>\n" };
      if (!(id ? req.method === "DELETE" : req.method === "GET")) return { status: 405, body: "use GET or DELETE\n" };
      const answer = actors.call(`form/${form}`, { method: req.method, path: id ?? "/" });
      return { status: answer.status, headers: { "content-type": "application/json", "cache-control": "no-store" }, body: answer.body };
    } catch (e) {
      console.error(`form/${form}:`, e);
      return unavailable(e);
    }
  },
});
