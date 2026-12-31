module cache_test;

import wasmkeep;
import wasmkeep_clients;

struct CacheTest {
    static void init() {
        auto store = kvClient("slow", 1).withReadCache(50);
        KvEntry e;
        ulong v;
        foreach (key; ["get", "absent", "put", "delete"]) {
            if (key == "put") {
                if (!store.put(key, "A", v)) return fail("put");
            } else if (key == "delete") {
                if (store.remove(key) != 1) return fail("delete");
            } else if (store.get(key, e) != (key == "get" ? 1 : 0)) return fail("get");
            foreach (_; 0 .. 2) {
                if (store.get(key, e) != 1 || e.value != cast(const(ubyte)[]) "B") return fail("stale");
            }
        }
        if (store.get("large", e) != 1 || e.version_ != 1 || e.value.length != (16 << 20) - 16 ||
            e.value[$-1] != 'z') return fail("legacy value");
        // helpers-0.27.0.txt, a case at a time from the fake host (sdks/test/delayed-kv.mjs).
        for (;;) {
            const next = call("vectors/next", "GET", "/");
            if (next.body.length == 0) break;
            string error;
            const said = one(cast(const(char)[]) next.body, error);
            if (error) return fail(error);
            call("vectors/said", "POST", "/", cast(const(ubyte)[]) said);
        }
        // A page of none would look like the end: the queue is not asked.
        const(DeadLetter)[] none;
        if (queueClient("queue/jobs").deadLettersAfter(0, 0, 0, none) || lastErrorKind() != "refused" ||
            lastError() != "queue answered 400: a page of dead letters has a limit of at least 1") return fail("limit 0");
    }

    /// What a case reads, or its error, as the file writes it.
    private static const(char)[] one(const(char)[] name, out string error) {
        import core.stdc.stdio : snprintf;

        static char[2048] said;
        size_t n;
        auto q = queueClient("queue/jobs");
        bool ok;
        if (name.length >= 8 && name[0 .. 8] == "workflow") {
            // client-error-vectors.txt: each is an error.
            auto w = workflowClient("orders");
            WorkflowStatus s;
            ok = name == "workflow-start" ? w.start("o1", null, s) : name == "workflow-cancel" ? w.cancel("o1", s) : w.status("o1", s);
        } else if (name == "queue.dead-delete") {
            const(ulong)[3] ids = [2, 9, 4];
            const(bool)[] gone;
            ok = q.deleteDeadLetters(ids[], gone);
            foreach (i, g; gone) n += snprintf(&said[n], said.length - n, "%s%d", i ? " ".ptr : "".ptr, g ? 1 : 0);
        } else {
            const(DeadLetter)[] dead;
            ok = name == "queue.dead" ? q.deadLetters(100, dead) : q.deadLettersAfter(9, 2, 100, dead);
            foreach (i, ref d; dead) {
                const m = d.message;
                n += snprintf(&said[n], said.length - n, "%s%llu/%u@%llu:", i ? " ".ptr : "".ptr, m.id, m.attempt, m.enqueuedAt);
                foreach (b; m.body) n += snprintf(&said[n], said.length - n, "%02x", b);
                n += snprintf(&said[n], said.length - n, "%s %llu %.*s", d.bodyOmitted ? "omitted".ptr : "".ptr, d.failedAt,
                    cast(int) d.reason.length, d.reason.ptr);
            }
        }
        if (!ok) {
            const kind = lastErrorKind(), text = lastError();
            n = snprintf(said.ptr, said.length, "%.*s|%.*s", cast(int) kind.length, kind.ptr, cast(int) text.length, text.ptr);
        }
        if (n >= said.length) error = "too long";
        return said[0 .. n];
    }
}

mixin Actor!CacheTest;
