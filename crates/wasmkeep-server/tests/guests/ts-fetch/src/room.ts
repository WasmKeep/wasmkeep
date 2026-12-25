// `GET /room/<question>?<name>`: what every SDK's client of a big room must
// answer alike (crates/wasmkeep-server/tests/room_langs.rs asks).
import { broadcast } from "@wasmkeep/sdk";

type Position = broadcast.Position;
const at = (p?: Position) => (p ? `${p.e}.${p.n}` : "-");

function said(h: broadcast.History): string {
  const head = `head ${at(h.head)} lost ${h.lost ? `${h.lost.e}.${h.lost.base}` : "-"} reset ${at(h.reset)} more ${h.more}`;
  return [head, ...h.messages.map((m) => `${at(m.position)} ${m.id ?? "-"} ${m.body}`)].join(" | ");
}

/** Answers `question` (the path after /room/) on the room `name`. */
export function answer(question: string, name: string): string {
  const room = new broadcast.Client(`room/${name}`);
  const publish = (...m: broadcast.Publish[]) => room.publish(m).map(at).join(" ");
  const questions: Record<string, () => string> = {
    publish: () => publish({ body: "plain", id: "x" }, { body: "\u{feff}body", id: "\u{feff}x" }),
    again: () => publish({ body: "other", id: "x" }, { body: "third" }),
    head: () => said(room.history()),
    history: () => said(room.history({ e: 1n, n: 0n })),
    after: () => said(room.history({ e: 1n, n: 1n }, 1)),
    last: () => said(room.history(undefined, 2000, 1)),
    elsewhere: () => said(room.history({ e: 9n, n: 9n })),
    page: () => new TextDecoder().decode(room.historyJSON({ e: 1n, n: 2n })),
    empty: () => publish(),
    nowhere: () => said(new broadcast.Client("nobody/a").history()),
  };
  if (!(question in questions)) return "no such question";
  try {
    return questions[question]();
  } catch (e) {
    return (e as Error).message;
  }
}
