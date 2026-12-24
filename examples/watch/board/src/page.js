// The page of Watch's board. Everything it shows comes from `status` and is
// put in as text, never as HTML.
const $ = (id) => document.getElementById(id);
const el = (tag, cls, ...kids) => {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  e.append(...kids);
  return e;
};
const icon = (name, label) => {
  const ns = "http://www.w3.org/2000/svg";
  const svg = document.createElementNS(ns, "svg");
  svg.setAttribute("class", "i " + name);
  if (label) {
    svg.setAttribute("role", "img");
    svg.setAttribute("aria-label", label);
  } else svg.setAttribute("aria-hidden", "true");
  const use = document.createElementNS(ns, "use");
  use.setAttribute("href", "#" + name);
  svg.append(use);
  return svg;
};
const words = { up: "up", down: "down", unknown: "not known" };
const span = (ms) => {
  const m = Math.max(0, Math.round(ms / 60000));
  if (m < 1) return "less than a minute";
  if (m < 90) return m + " min";
  if (m < 48 * 60) return Math.round(m / 60) + " h";
  return Math.round(m / 1440) + " days";
};
// "n:bad" as a share, never rounded up to 100 %.
const pct = (s) => {
  const [n, bad] = (s || "").split(":").map(Number);
  if (!n) return "–";
  return bad ? (Math.floor(((n - bad) / n) * 10000) / 100).toFixed(2) + " %" : "100 %";
};
let data = null;
let open = null; // the check whose details are shown
let more = null;
const closed = new Set(); // groups the reader closed, or opened
const opened = new Set();

const certDays = (c) => (c.cert_until ? Math.floor((c.cert_until * 1000 - data.now) / 86400000) : null);
const certSoon = (c) => c.cert_until && certDays(c) < c.cert_days;

function row(c) {
  const state = c.state === "up" && (certSoon(c) || c.failing) ? "warn" : c.state;
  const b = el("button", "", icon(state, state === "warn" ? "up, with a warning" : words[state]), el("span", "name", c.name));
  const bars = el("span", "bars");
  bars.setAttribute("aria-hidden", "true");
  for (const h of c.hours) bars.append(el("i", h ? (h[1] ? "b" : "g") : ""));
  b.append(bars, el("span", "pct small", pct(c.d30)));
  let why = "";
  if (c.state === "down") why = `Down for ${span(data.now - c.since)}: ${c.detail}`;
  else if (c.unable) why = `No probe can make this check: ${c.detail}`;
  else if (c.state === "unknown" && c.failing) why = `Fails, too early to call it down: ${c.detail}`;
  else if (c.state === "unknown") why = c.last ? `No news for ${span(data.now - c.last)}` : "Not checked yet";
  else if (c.failing) why = `Fails from ${c.failing} place${c.failing > 1 ? "s" : ""}: ${c.detail}`;
  else if (certSoon(c)) why = `The certificate ends in ${certDays(c)} days`;
  if (why) b.append(el("span", "why small " + state, why));
  b.setAttribute("aria-expanded", String(open === c.id));
  b.addEventListener("click", () => show(open === c.id ? null : c.id));
  const r = el("div", "row", b);
  if (open === c.id) r.append(detail(c));
  return r;
}

function detail(c) {
  const dl = el("dl", "small");
  const add = (k, v) => dl.append(el("dt", "", k), el("dd", "", v));
  add("Checks", `${c.target} (${c.kind}, every ${c.every_s / 60} min)`);
  if (c.since) add("Since", new Date(c.since).toLocaleString());
  if (c.ms != null && c.last) add("Last answer", `${c.ms} ms, ${span(data.now - c.last)} ago: ${c.detail || "ok"}`);
  add("Up, 30 days", pct(c.d30));
  add("Up, 90 days", pct(c.d90));
  if (c.cert_until) add("Certificate", `until ${new Date(c.cert_until * 1000).toLocaleDateString()} (${certDays(c)} days)`);
  for (const s of (more && more.seen) || [])
    add("From " + s.probe, `${s.ok == null ? "cannot check" : s.ok ? "works" : "fails"}: ${s.detail || "ok"} (${span(data.now - s.at)} ago)`);
  const ul = el("ul", "small");
  for (const e of (more && more.events) || [])
    ul.append(el("li", e.state, `${new Date(e.at).toLocaleString()}: ${words[e.state]}${e.detail ? ", " + e.detail : ""}`));
  return el("div", "more", dl, ul);
}

async function show(id) {
  open = id;
  more = null;
  draw();
  if (!id) return;
  const r = await fetch("check?id=" + encodeURIComponent(id)).catch(() => null);
  if (r && r.ok && open === id) {
    more = await r.json();
    draw();
  }
}

function draw() {
  if (!data) return;
  const focus = document.activeElement && document.activeElement.closest(".row");
  const at = focus && focus.dataset.id;
  const by = (s) => data.checks.filter((c) => c.state === s).length;
  const [up, down, none] = [by("up"), by("down"), by("unknown")];
  const head = !data.checks.length
    ? "No checks yet"
    : down
      ? `${down} down, ${up} up${none ? `, ${none} not known` : ""}`
      : none
        ? `${up} up, ${none} not known`
        : `All ${up} up`;
  $("head").textContent = head;
  document.title = head + " - Watch";

  const notes = [];
  const silent = data.probes.filter((p) => p.silent);
  for (const p of silent)
    notes.push(p.news ? `No news from probe ${p.name} for ${span(data.now - p.news)}.` : `Probe ${p.name} has not reported yet.`);
  if (silent.length && silent.length === data.probes.length) notes.push("No probe reports: nothing below is current.");
  if (!data.webhook) notes.push("No webhook is set: alerts are shown here only.");
  else if (data.waiting > 0) notes.push(`${data.waiting} alerts wait for the webhook.`);
  if (data.refused > 0) notes.push(`The webhook refused ${data.refused} alerts in the last 7 days. They were not sent.`);
  $("notes").replaceChildren(...notes.map((n) => el("p", "warn", icon("warn"), el("span", "", n))));

  const find = $("find").value.trim().toLowerCase();
  const list = data.checks.filter((c) => !find || `${c.name} ${c.group} ${c.target} ${c.kind}`.toLowerCase().includes(find));
  const out = [];
  const box = (cs, cls) => {
    const d = el("div", "list" + cls);
    for (const c of cs) {
      const r = row(c);
      r.dataset.id = c.id;
      d.append(r);
    }
    return d;
  };
  const bad = list.filter((c) => c.state === "down");
  if (bad.length) out.push(el("h2", "", "Down now"), box(bad, " trouble"));
  const groups = new Map();
  for (const c of list) {
    const g = c.group || "Other";
    if (!groups.has(g)) groups.set(g, []);
    groups.get(g).push(c);
  }
  for (const [name, all] of groups) {
    // Those that are down stand above, and still count in their group.
    const cs = all.filter((c) => c.state !== "down");
    if (!cs.length) continue;
    const d = el("details", "group");
    const look = cs.some((c) => c.state !== "up" || c.failing || certSoon(c));
    d.open = Boolean(find) || opened.has(name) || (!closed.has(name) && (look || cs.some((c) => c.id === open) || groups.size < 6));
    const good = cs.filter((c) => c.state === "up").length;
    const s = el("summary", "", el("span", "chev", icon("chev")), el("span", "", name), el("span", "small muted", good === all.length ? `${good} up` : `${good} of ${all.length} up`));
    s.addEventListener("click", () => {
      (d.open ? closed : opened).add(name);
      (d.open ? opened : closed).delete(name);
    });
    d.append(s, box(cs, ""));
    out.push(d);
  }
  if (!list.length && find) out.push(el("p", "muted", "No check has this in its name, group or address."));
  $("checks").replaceChildren(...out);
  if (at) document.querySelector(`.row[data-id="${CSS.escape(at)}"]>button`)?.focus({ preventScroll: true });

  const names = new Map(data.checks.map((c) => [c.id, c.name]));
  const events = data.events.map((e) =>
    el("li", "", icon(e.state, words[e.state]), el("span", "", names.get(e.id) || e.id, el("br"), el("span", "small muted", `${new Date(e.at).toLocaleString()}${e.detail ? ": " + e.detail : ""}`))),
  );
  $("events").replaceChildren(...(events.length ? events : [el("li", "muted", "Nothing changed yet.")]));
  $("foot").textContent = `The bars are the last 24 hours, the share the last 30 days. Updated ${new Date(data.now).toLocaleTimeString()}.`;
}

async function load() {
  const r = await fetch("status").catch(() => null);
  if (r && r.status === 401) return location.reload();
  if (r && r.ok) {
    data = await r.json();
    draw();
  } else $("notes").replaceChildren(el("p", "down", icon("down"), el("span", "", "Watch does not answer. What is below may be old.")));
}
$("find").addEventListener("input", draw);
load();
setInterval(() => document.hidden || load(), 30000);
document.addEventListener("visibilitychange", () => document.hidden || load());
