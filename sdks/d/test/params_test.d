/++
The parameter test actor of run.sh (params.mjs runs its init): an unsigned
integer an SQLite INTEGER cannot hold fails the statement with a "bind"
error before the host is called; the largest one that fits, and smaller
unsigned types, reach the host unchanged.
+/
module params_test;

import wasmkeep;

struct ParamsTest {
    static void init() {
        enum want1 = "parameter 1: out of range for an SQLite integer";
        enum want2 = "parameter 2: out of range for an SQLite integer";
        if (exec("INSERT INTO t (n) VALUES (?)", ulong.max) != -1) return fail("exec ran with ulong.max");
        if (lastErrorKind != "bind" || lastError != want1) return fail("exec: not a bind error");
        if (execDurable("INSERT INTO t (n) VALUES (?)", cast(ulong) long.max + 1) != -1)
            return fail("execDurable ran with long.max + 1");
        if (lastErrorKind != "bind" || lastError != want1) return fail("execDurable: not a bind error");
        if (query("SELECT ?, ?", 1, ulong.max).ok) return fail("query ran with ulong.max");
        if (lastErrorKind != "bind" || lastError != want2) return fail("query: not a bind error");
        // What fits is sent as is (params.mjs checks the values).
        if (exec("INSERT INTO t (n, m) VALUES (?, ?)", cast(ulong) long.max, uint.max) != 1)
            return fail("exec of values in range");
    }
}

mixin Actor!ParamsTest;
