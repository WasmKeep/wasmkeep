// `wasi:http/types`, `wasi:http/outgoing-handler` and `wasi:io/poll` for
// node's tests of src/http.ts: every request is answered at once with 200
// and an empty body, and the request's headers and written body are kept.
// `refuseNext` makes the next requests be refused as over the host's limit.

/** What each request sent: its headers and the chunks of its body. */
export const sent: { headers: [string, Uint8Array][]; chunks: Uint8Array[]; finished: boolean }[] = [];
let refusals = 0;
let failure: string | undefined;
let reply: Uint8Array = new Uint8Array();
export function failHead(tag: string): void { failure = tag; }
export function respond(bytes: Uint8Array): void { reply = bytes; }
export function refuseNext(n: number): void { refusals = n; }
export function reset(): void { sent.length = 0; refusals = 0; failure = undefined; reply = new Uint8Array(); }

const disposable = { [Symbol.dispose]() {} };
const closed = () => { throw { payload: { tag: "closed" } }; };

export class Fields {
    constructor(public list: [string, Uint8Array][] = []) {}
    static fromList(list: [string, Uint8Array][]) { return new Fields(list); }
    entries() { return this.list; }
    [Symbol.dispose]() {}
}

export class OutgoingBody {
    constructor(public at: (typeof sent)[number]) {}
    write() {
        const at = this.at;
        return { blockingWriteAndFlush(b: Uint8Array) { at.chunks.push(b); }, ...disposable };
    }
    static finish(body: OutgoingBody, _trailers: unknown) { body.at.finished = true; }
    [Symbol.dispose]() {}
}

export class OutgoingRequest {
    at: (typeof sent)[number];
    constructor(headers: Fields) {
        this.at = { headers: headers.list, chunks: [], finished: false };
    }
    setMethod(_m: unknown) {}
    setScheme(_s: unknown) {}
    setAuthority(_a: unknown) {}
    setPathWithQuery(_p: unknown) {}
    body() { return new OutgoingBody(this.at); }
    [Symbol.dispose]() {}
}

export class RequestOptions {
    setConnectTimeout(_t: bigint) {}
    setFirstByteTimeout(_t: bigint) {}
    setBetweenBytesTimeout(_t: bigint) {}
}

export class IncomingBody {
    stream() {
        let left = reply;
        function read(want: bigint) {
            if (!left.length) return closed();
            const part = left.subarray(0, Number(want));
            left = left.subarray(part.length);
            return part;
        }
        return { read, blockingRead: read, subscribe: () => disposable, ...disposable };
    }
    static finish(_b: IncomingBody) {
        return { get: () => ({ tag: "ok", val: { tag: "ok", val: undefined } }), subscribe: () => disposable, ...disposable };
    }
    [Symbol.dispose]() {}
}

export function httpErrorCode(_e: unknown) { return undefined; }

export function handle(request: OutgoingRequest, _options: RequestOptions) {
    let answer: unknown;
    if (failure) {
        answer = { tag: "ok", val: { tag: "err", val: { tag: failure } } };
    } else if (refusals > 0) {
        refusals -= 1;
        answer = { tag: "ok", val: { tag: "err", val: { tag: "connection-limit-reached" } } };
    } else {
        sent.push(request.at);
        const response = {
            status: () => 200,
            headers: () => new Fields(),
            consume: () => new IncomingBody(),
            ...disposable,
        };
        answer = { tag: "ok", val: { tag: "ok", val: response } };
    }
    return { get: () => answer, subscribe: () => disposable, ...disposable };
}

export function poll(pollables: unknown[]) { return Uint32Array.from(pollables.keys()); }

// Importing toRequest also links the response side of the handler.
export class OutgoingResponse {}
export class ResponseOutparam {}
