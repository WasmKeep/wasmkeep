// `GET /nats/<question>?<name>`: what every SDK's NATS client must answer alike
// (../../nats-actor/src/langs.rs is the Rust one;
// crates/wasmkeep-server/tests/connect_langs.rs asks).
import * as nats from "@wasmkeep/sdk/nats";
import { bytes } from "./script";

const yes = (b: boolean) => (b ? "yes" : "no");

function stream(subject: string, headers: Record<string, string>): string {
  const a = nats.publishToStream("main", subject, "1", { headers });
  return `${a.stream} ${a.sequence} ${a.duplicate}`;
}

function publish(binding: string, subject: string, payload: string | Uint8Array): string {
  nats.publish(binding, subject, payload);
  return "published";
}

const replied = (r: nats.Reply) => `${new TextDecoder().decode(bytes(r.payload))} ${nats.header(r, "x-langs") ?? "nothing"}`;

/** Answers `question` (the path after /nats/) on `name`. */
export function answer(question: string, name: string): string {
  const questions: Record<string, () => string> = {
    publish: () => publish("main", `${name}.heard`, "1"),
    stream: () => stream(`${name}.stream`, { "Nats-Msg-Id": "k1" }),
    "stream-refused": () => stream(`${name}.stream`, { "Nats-Expected-Last-Sequence": "9" }),
    "no-stream": () => stream(`${name}.none`, {}),
    request: () => replied(nats.request("main", `${name}.echo`, "hé", { headers: [["X-Asked", "asked"]] })),
    nobody: () => replied(nats.request("main", `${name}.nobody`, "1")),
    late: () => replied(nats.request("main", `${name}.silent`, "1", { timeoutMs: 200 })),
    refused: () => publish("main", "$SYS.no", "1"),
    nowhere: () => publish("nowhere", `${name}.heard`, "1"),
    down: () => publish("down", `${name}.heard`, "1"),
    large: () => publish("main", `${name}.heard`, new Uint8Array(1_500_000)),
  };
  if (!(question in questions)) return "no such question";
  try {
    return questions[question]();
  } catch (e) {
    if (!(e instanceof nats.NatsError)) throw e;
    const codes = `${e.code ?? "-"} ${e.errCode ?? "-"}`;
    return `${e.kind} ${codes} ${yes(e.unknownOutcome)} ${yes(e.safeToRetry)}: ${e.message}`;
  }
}
