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
    }
}

mixin Actor!CacheTest;
