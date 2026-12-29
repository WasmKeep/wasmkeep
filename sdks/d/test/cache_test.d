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
        // helpers-0.27.0.txt, as the fake host answers it (sdks/test/delayed-kv.mjs).
        enum old = "queue answered 404: the queue's class is built with an SDK before 0.27, which cannot do this: build it again and deploy it";
        auto q = queueClient("queue/jobs");
        const(DeadLetter)[] dead;
        const(bool)[] gone;
        const(ulong)[3] ids = [2, 9, 4];
        if (!q.deadLettersAfter(9, 2, 100, dead) || dead.length != 1 || dead[0].message.id != 4 ||
            dead[0].failedAt != 9 || dead[0].reason != "attempts exhausted") return fail("page");
        if (q.deadLettersAfter(9, 2, 100, dead) || lastErrorKind() != "refused" || lastError() != old) return fail("older page");
        if (!q.deleteDeadLetters(ids[], gone) || gone.length != 3 || !gone[0] || gone[1] || !gone[2]) return fail("delete");
        if (q.deleteDeadLetters(ids[], gone) || lastErrorKind() != "refused" || lastError() != old) return fail("older delete");
    }
}

mixin Actor!CacheTest;
