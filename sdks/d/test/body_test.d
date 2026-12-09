/++
The test actor of run.sh: fetch reads the body without trapping and
answers 200 with its length, or 400 when the read failed.
+/
module body_test;

import wasmkeep;

struct BodyTest {
    static void init() {}

    static Response fetch(ref Request req) {
        const(ubyte)[] bytes;
        if (!req.readBody(bytes)) return replyText(400, "failed\n");
        return reply(200, "%d\n", cast(int) bytes.length);
    }
}

mixin Actor!BodyTest;
