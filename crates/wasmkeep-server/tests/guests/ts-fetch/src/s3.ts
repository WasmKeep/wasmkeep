import * as s3 from "@wasmkeep/sdk/s3";

const key = "a//b +.jpg";

export function answer(q: string): string {
  try {
    switch (q) {
      case "put": case "conflict": case "lost":
        return s3.put("main", q === "put" ? key : q, new Uint8Array([97, 98, 99]), {
          contentType: "image/jpeg", ifAbsent: true,
        }) ?? "";
      case "head": {
        const i = s3.head("main", key);
        return i ? `${i.size} ${i.contentType}` : "none";
      }
      case "get": case "broken": {
        const o = s3.get("main", q === "get" ? key : q, { range: { offset: 1n, length: 2n } });
        return o ? `${o.info.size} ${new TextDecoder().decode(o.body)}` : "none";
      }
      case "list": {
        const p = s3.list("main", "a/", { limit: 1 });
        return `${p.entries[0].key} ${p.next}`;
      }
      case "download": return String(s3.linkDownload("main", key).includes("X-Amz-Expires=300&"));
      case "upload": return String(s3.linkUpload("main", key, { size: 3, contentType: "image/jpeg" })
        .includes("content-length%3Bcontent-type%3Bhost"));
      case "delete": s3.delete("main", key); return "ok";
      default: return "unknown";
    }
  } catch (e) {
    if (!(e instanceof s3.S3Error)) throw e;
    return `${e.kind} ${e.unknownOutcome} ${e.safeToRetry}`;
  }
}
