"""The pattern callers (directory, aggregate, the mapped kv client, the shard
admin) against the shared vectors (conformance/patterns/README.md), the
specification of every SDK, and against fake actors: the retries they make
and the ones they never make."""

import os
import unittest

import host_stub  # noqa: F401 - before wasmkeep
from host_stub import Response, fail

from wasmkeep import aggregate, directory, kv, room, shard
from wasmkeep.wire import Reader, Writer

_SRC = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "crates", "wasmkeep-sdk", "src")


def vectors(path):
    with open(os.path.join(_SRC, path), encoding="utf-8") as f:
        out = [line for line in f.read().split("\n") if line and not line.startswith("#")]
    assert out, path
    return out


def host(answer):
    calls = []

    def handle(address, request):
        calls.append((address, request.method, request.path, list(request.headers), bytes(request.body)))
        return answer(address, request, len(calls))

    host_stub.install(handle)
    return calls


def moved(version, hint=None):
    w = Writer().bytes(b"moved").u64(version)
    if hint is not None:
        w.bytes(hint.encode())
    return w.finish()


# ----------------------------------------------------------------- directory


class Directory(unittest.TestCase):
    def test_point_vectors(self):
        for line in vectors("directory/point-vectors.txt"):
            key, want = line.split(" ")
            self.assertEqual(directory.point(bytes.fromhex(key)), int(want, 16), line)
        self.assertEqual(directory.point("user:42"), directory.point(b"user:42"))

    def test_map_lookup_and_client(self):
        m = directory.Map(3, [directory.Entry(0, 1 << 62, "kv/m.0", 2), directory.Entry(1 << 62, None, "kv/m.1", 3)])
        self.assertEqual(m.lookup((1 << 64) - 1).target, "kv/m.1")
        self.assertEqual(directory.decode_map(directory.encode_map(m)), m)
        for bad in (directory.encode_map(m) + b"\0", directory.encode_map(m)[:20]):
            with self.assertRaises(directory.DirectoryError):
                directory.decode_map(bad)
        calls = host(lambda a, r, n: Response(200, directory.encode_lookup_reply(3, m.entries[1])) if r.path.endswith("lookup") else Response(409, Writer().u64(9).finish()))
        d = directory.Client("directory/shard:m")
        self.assertEqual(d.lookup(1 << 63), (m.entries[1], 3))
        self.assertEqual(calls[0][:3], ("directory/shard:m", "POST", "/wasmkeep-directory/v1/lookup"))
        with self.assertRaises(directory.DirectoryError) as cm:
            d.entries()
        self.assertEqual((cm.exception.status, cm.exception.version), (409, 9))


# ----------------------------------------------------------------- aggregate


def answer_of(address, o):
    """A Response, or the host's failure, for an outcome of client-vectors."""
    if o.startswith("status:"):
        # `+<value>`: an `x-wasmkeep-outcome` header, its name in lower then
        # mixed case, alternately.
        s, *values = o[len("status:") :].split("+")
        headers = [("x-wasmkeep-outcome" if i % 2 == 0 else "X-WasmKeep-Outcome", v) for i, v in enumerate(values)]
        return Response(int(s), b"" if s in ("200", "204") else b"x", headers)
    parts = o[len("call:") :].split(":")
    return fail(parts[0], parts[1] if len(parts) > 1 else None)


def respond(r):
    if isinstance(r, Response):
        return r
    raise r


class Aggregate(unittest.TestCase):
    def test_client_vectors_errors_and_the_one_retry(self):
        seen = 0
        for line in vectors("aggregate/client-vectors.txt"):
            f = line.split("|")
            if f[0] != "error":
                continue
            seen += 1
            for second in ("status:200", "status:503"):
                calls = host(lambda a, r, n: respond(answer_of(a, f[1] if n == 1 else second)))
                c = aggregate.Client("t", route=aggregate.Leaves(2))
                kind = "ok"
                try:
                    # "a" picks leaf 1 of 2 (shape-vectors.txt); the next is leaf 0.
                    c.add_durable("a", [("total", 1)])
                except aggregate.AggregateError as e:
                    kind = e.kind
                self.assertEqual(calls[0][:3], ("leaf/t.1", "POST", "/wasmkeep-aggregate/v1/add-durable"), line)
                if f[3] == "next":
                    self.assertEqual(len(calls), 2, line)
                    self.assertEqual(calls[1][0], "leaf/t.0", line)
                    self.assertEqual(calls[1][4], calls[0][4], line)
                    self.assertEqual(kind, "ok" if second == "status:200" else "full", line)
                else:
                    self.assertEqual(len(calls), 1, f"{line}: retried")
                    self.assertEqual(kind, f[2], line)
        self.assertGreater(seen, 10)

    def leaf_map(self, s):
        entries = []
        for e in s.split(";"):
            lo, leaf = e.split(":")
            if entries:
                entries[-1].hi = int(lo, 16)
            entries.append(directory.Entry(int(lo, 16), None, f"leaf/t.{leaf}", 1))
        return directory.Map(1, entries)

    def test_client_vectors_the_next_leaf(self):
        seen = 0
        for line in vectors("aggregate/client-vectors.txt"):
            f = line.split("|")
            if f[0] != "next":
                continue
            seen += 1
            p = int(f[2], 16)
            if f[1].startswith("leaves:"):
                clients = [aggregate.Client("t", route=aggregate.Leaves(int(f[1][len("leaves:") :])))]
            else:
                m = self.leaf_map(f[1][len("map:") :])
                clients = [aggregate.Client("t", route=aggregate.Snapshot(m)), aggregate.Client("t", route=aggregate.Directory())]

                def lookup(a, r, n, m=m):
                    self.assertEqual((a, r.path), ("directory/agg:t", "/wasmkeep-directory/v1/lookup"))
                    return Response(200, directory.encode_lookup_reply(1, m.lookup(Reader(bytes(r.body)).u64())))

                host(lookup)
            for c in clients:
                first, next_point = c._leaf_at(p)
                self.assertEqual(first, f"leaf/t.{f[3]}", line)
                self.assertEqual(c._next_leaf(p, first, next_point), None if f[4] == "-" else f"leaf/t.{f[4]}", line)
        self.assertGreater(seen, 0)

    def test_shape_vectors_the_leaf_a_route_picks(self):
        seen = 0
        for line in vectors("aggregate/shape-vectors.txt"):
            f = line.split("|")
            if f[0] == "route":  # the tree's shape is the nodes'
                seen += 1
                self.assertEqual(aggregate.leaf_for(directory.point(bytes.fromhex(f[1])), int(f[2])), int(f[3]), line)
        self.assertGreater(seen, 0)

    def decoded(self, message, body):
        try:
            if message.startswith("read-reply:"):
                ts = aggregate.decode_read_reply(body, int(message.split(":")[1]))
                return ";".join("-" if t is None else f"{t.count},{t.sum}" for t in ts)
            if message.startswith("list-reply:"):
                p = aggregate.decode_list_reply(body, int(message.split(":")[1]))
                return ";".join([str(int(p.more))] + [f"{s},{t.count},{t.sum}" for s, t in p.entries])
            s = aggregate.decode_stats(body)
            return ",".join(str(v) for v in vars(s).values())
        except aggregate.AggregateError as e:
            self.assertEqual(e.kind, "invalid")
            return "invalid"

    def encoded(self, message, value):
        if message == "add":
            return aggregate.encode_add([(a.split("=")[0], int(a.split("=")[1])) for a in value.split(";")])
        if message == "setup":
            return Writer().u64(int(value)).finish()
        if message == "read":
            names = value.split(";")
            w = Writer().u64(len(names))
            for s in names:
                w.bytes(s.encode())
            return w.finish()
        if message == "list":
            prefix, after, n = value.split(",")
            return Writer().bytes(prefix.encode()).bytes(after.encode()).u64(int(n)).finish()
        return b""

    def test_wire_vectors(self):
        firsts, replies = set(), 0
        for line in vectors("aggregate/wire-vectors.txt"):
            message, body, want = line.split("|")
            if message.startswith(("read-reply:", "list-reply:")) or message == "stats-reply":
                replies += 1
                self.assertEqual(self.decoded(message, bytes.fromhex(body)), want, line)
            elif message in ("add", "setup", "read", "list", "stats") and message not in firsts:
                # A request's first line is the bytes this client writes.
                firsts.add(message)
                self.assertEqual(self.encoded(message, want).hex(), body, line)
        self.assertEqual(len(firsts), 5)
        self.assertGreater(replies, 10)

    def test_batch_vectors_signed_framing(self):
        # Sealed batches are the nodes'; an add frames series and signed
        # amounts the same way, so each sealed series and sum, as an add,
        # reads back as the same bytes and bits.
        seen = 0
        for line in vectors("aggregate/batch-vectors.txt"):
            f = line.split("|")
            if f[0].startswith("cut:"):
                continue
            seen += 1
            r = Reader(bytes.fromhex(f[1]))
            rows = []
            for _ in range(r.u64()):
                s, _count, bits = r.bytes(), r.u64(), r.u64()
                rows.append((s.decode(), bits))
            back = Reader(aggregate.encode_add([(s, bits - (1 << 64) if bits >= 1 << 63 else bits) for s, bits in rows]))
            self.assertEqual(back.u64(), len(rows))
            for s, bits in rows:
                self.assertEqual((back.bytes().decode(), back.u64()), (s, bits), line)
        self.assertGreater(seen, 0)

    def test_requests_and_validation(self):
        def answer(a, r, n):
            if r.path.endswith("/read"):
                return Response(200, Writer().u64(1).u64(3).u64((1 << 64) - 2).u64(0).finish())
            if r.path.endswith("/setup"):
                return Response(409)
            return Response(204)

        calls = host(answer)
        c = aggregate.Client("views", route=aggregate.Leaves(8), leaf_class="l", sum_class="s", directory_class="d")
        c.add("user:42", [("total", 1)])
        self.assertEqual(calls[0][0], f"l/views.{aggregate.leaf_for(directory.point('user:42'), 8)}")
        self.assertEqual(c.read(["total", "page:x"]), [aggregate.Total(3, -2), None])
        with self.assertRaises(aggregate.AggregateError) as cm:
            c.setup(4)
        self.assertEqual(cm.exception.kind, "conflict")
        n = len(calls)
        for f in (
            lambda: c.add("k", []),
            lambda: c.add("k", [("", 1)]),
            lambda: c.add("k", [("a\n", 1)]),
            lambda: c.add("k", [("a", 1 << 63)]),
            lambda: c.add("k", [("a", True)]),
            lambda: c.setup(0),
            lambda: c.list("p", limit=0),
            lambda: aggregate.Client("Bad"),
            lambda: aggregate.Client("t", route=aggregate.Snapshot(directory.Map(1, [directory.Entry(0, None, "leaf/other.0", 1)]))).add("k", [("a", 1)]),
            lambda: aggregate.Client("t", route=aggregate.Snapshot(directory.Map(1, [directory.Entry(0, None, "leaf/t.01", 1)]))).add("k", [("a", 1)]),
        ):
            with self.assertRaises(aggregate.AggregateError) as cm:
                f()
            self.assertEqual(cm.exception.kind, "invalid")
        self.assertEqual(len(calls), n, "an invalid request was sent")


# ------------------------------------------------------------------- shard

USERS = shard.Names("kv", "users")
M = shard.Names("kv", "m")


def span(s):
    lo, hi = s.split("-")
    return int(lo, 16), None if hi == "max" else int(hi, 16)


class Shard(unittest.TestCase):
    def test_summary_asks_no_shard_and_status_is_summary_source_and_sizes(self):
        keeper = (
            Writer().u64(1).u64(7).bytes(b"kv/users.0").bytes(b"kv/users.1").bytes(b"granted").u64(100).u64(0)
            .u64(6).u64(0).finish()
        )
        view = (
            Writer().u64(0).u64(2).u64(7).u64(6).u64(1)
            .u64(0).u64(0).u64(0).bytes(b"serving").u64(0).u64(2).u64(4).u64(31)
            .u64(0).finish()
        )

        def answer(address, request, _n):
            op = request.path[len(shard.PREFIX):]
            if (address, op) == ("kv/users", "status"):
                return Response(200, keeper)
            if (address, op) == ("kv/users", "policy"):
                return Response(404, b"not a shard path\n")
            if (address, op) == ("kv/users.0", "inspect"):
                return Response(200, view)
            if (address, op) == ("kv/users.1", "inspect"):
                return Response(404, b"not a shard path\n")
            if op == "status":
                return Response(200, Writer().u64(0).u64(0).finish())
            if (address, op) == ("kv/users.0", "cancel"):
                return Response(200, b"cancelling")
            raise AssertionError((address, op))

        calls = host(answer)
        fio = FakeIo()
        admin = shard.Admin("kv", "users", io=fio.io())
        s = admin.summary()
        self.assertEqual(s.keeper.current.op, 7)
        self.assertEqual(len(s.map.entries), 2)
        self.assertEqual(s.auto.state, "off", "a keeper without a policy route reads as off")
        self.assertEqual([c[0] for c in calls], ["kv/users", "kv/users"])
        self.assertEqual(fio.lookups, 1)
        del calls[:]
        src = admin.source()
        self.assertIsNotNone(src.source)
        self.assertEqual(len(src.map.entries), 2)
        self.assertEqual([c[0] for c in calls], ["kv/users", "kv/users.0"])
        del calls[:]
        sizes = admin.sizes()
        self.assertEqual([(z.rows, z.bytes) for z in sizes], [(3, 30), (None, None)])
        del calls[:]
        st = admin.status()
        self.assertEqual(st.shards, sizes)
        self.assertIsNotNone(st.source)
        self.assertEqual([c[0] for c in calls], ["kv/users", "kv/users.0", "kv/users.0", "kv/users.1"])
        # A cancel is for the change that it names, and no other.
        del calls[:]
        self.assertFalse(admin.cancel(6))
        self.assertEqual([c[0] for c in calls], ["kv/users"])
        self.assertTrue(admin.cancel(7))
        self.assertEqual([c[0] for c in calls], ["kv/users", "kv/users", "kv/users.0"])

    def test_a_policy_that_could_flap_is_refused_and_the_status_decodes(self):
        self.assertIsNone(shard.Policy().check())
        self.assertIsNotNone(shard.Policy(merge_below=40 << 20).shape())
        small = shard.Policy(interval_ms=40, split_above=600, merge_below=300, gap_ms=40)
        self.assertIsNone(small.shape())
        self.assertIsNotNone(small.check())
        p = shard.Policy()
        w = Writer().u64(2).bytes(b"one key").bytes(b"kv/m.0 0").u64(7).u64(1)
        for f in p._fields():
            w.u64(f)
        s = shard.decode_auto_status(w.u64(5).bytes(b"idle").finish())
        self.assertEqual(s, shard.AutoStatus("stopped", "one key", "kv/m.0 0", 7, p, 5, "idle"))
        self.assertEqual(len(shard.encode_auto(None)), 8)

    def test_the_policy_shard_bound_is_the_directorys(self):
        self.assertEqual(shard.Policy().max_shards, 64)
        for n in (64, 65, 4096):
            self.assertIsNone(shard.Policy(max_shards=n).shape(), n)
        self.assertEqual(shard.Policy(max_shards=4097).shape(), "max_shards must be 1 to 4096")
        self.assertIsNotNone(shard.Policy(max_shards=0).shape())

    def test_shape_vectors(self):
        routes = shapes = 0
        for line in vectors("shard/shape-vectors.txt"):
            f = line.split("|")
            if f[0] == "route":
                routes += 1
                self.assertEqual(shard.shape_shard(int(f[2]), directory.point(bytes.fromhex(f[1]))), int(f[3]), line)
                continue
            # The map setup(n) builds: n - 1 widest cuts, each to the next shard.
            shapes += 1
            m = directory.Map(1, [directory.Entry(0, None, "0", 1)])
            for s in range(1, int(f[1])):
                lo, at = shard.widest_cut(m)
                i = next(i for i, e in enumerate(m.entries) if e.lo == lo)
                e = m.entries[i]
                m.entries.insert(i + 1, directory.Entry(at, e.hi, str(s), 1))
                e.hi = at
            got = ";".join(f"{e.lo:016x}:{e.target}" for e in m.entries)
            self.assertEqual(got, f[3], f"shape {f[1]}")
        self.assertTrue(routes and shapes)

    def test_a_keeper_put_back_is_told_and_repair_refuses(self):
        # ADR 0058: only the repair of the Rust or the TypeScript SDK confirms it.
        seen = 0
        names = shard.Names("kv", "users", "directory")
        m = directory.Map(1, [directory.Entry(0, None, "kv/users.0", 1)])
        for line in vectors("shard/wire-019-vectors.txt"):
            message, body, want = line.split("|")
            if message != "keeper-status-0.19":
                continue
            seen += 1
            keeper = shard.decode_keeper_status(bytes.fromhex(body))
            back = want.startswith("unconfirmed=1")
            self.assertEqual(keeper.unconfirmed, back, line)
            view = shard.ShardView(True, 1, 1, 1, [shard.RangeView(0, None, "serving", False, 1, 1, 1)], None)
            lines = shard.analyze(names, 0, [view], keeper, m)
            self.assertEqual([str(x) for x in lines if x.blocks()], ["unconfirmed"] if back else [], line)
            report = shard.Report(0, lines, [view], keeper, m)
            if back:
                with self.assertRaisesRegex(shard.ShardError, "the Rust or the TypeScript SDK") as cm:
                    shard.repair_plan(names, report)
                self.assertEqual(cm.exception.kind, "refused")
            else:
                shard.repair_plan(names, report)
        self.assertGreater(seen, 1)

    def test_setup_brings_the_first_shards_word_where_it_is_asked_for(self):
        # ADR 0058, section 4: a keeper that is set up asks for nothing more.
        plain = Writer().u64(1).bytes(b"directory").finish()
        for first, word in ((None, None), ((200, 0), 0), ((200, 1), 1), ((404, None), 1)):
            def answer(address, r, n):
                if r.path.endswith("/lived"):
                    self.assertEqual(address, "kv/m.0")
                    return Response(first[0], b"" if first[1] is None else Writer().u64(first[1]).finish())
                self.assertEqual(address, "kv/m")
                if first is not None and r.body == plain:
                    return Response(409, b"ask the first shard whether the map has lived, then set up again\n")
                return Response(200, Writer().u64(1).finish())

            calls = host(answer)
            self.assertEqual(shard.Admin("kv", "m", io=FakeIo().io()).setup(1), 1)
            sent = [c[4] for c in calls if c[2].endswith("/setup")]
            want = [plain] if word is None else [plain, plain + Writer().u64(word).finish()]
            self.assertEqual(sent, want, first)
        # Any other answer of it ends the setup, and nothing is sent after it.
        calls = host(lambda a, r, n: Response(503, b"later") if r.path.endswith("/lived") else Response(409, b"ask the first shard whether the map has lived"))
        with self.assertRaises(shard.ShardError):
            shard.Admin("kv", "m", io=FakeIo().io()).setup(1)
        self.assertEqual(len(calls), 2)

    def test_check_vectors_as_refusals(self):
        # The nodes' decision; a caller reads its outcome as a refusal.
        seen = 0
        for line in vectors("shard/check-vectors.txt"):
            answer = line.split("|")[3]
            if answer == "serve":
                continue
            seen += 1
            tag, n = answer.split(" ")
            body = Writer().bytes(tag.encode()).u64(int(n)).finish()
            status = 409 if tag == "moved" else 503
            a = shard.parse_refusal(status, body)
            self.assertEqual((a.kind, a.version if tag == "moved" else a.delay_ms, a.hint), (tag, int(n), None), line)
            self.assertIsNone(shard.parse_refusal(1312 - status, body), line)
        self.assertGreater(seen, 0)

    def decoded(self, message, body):
        def o(v):
            return "-" if v is None else str(v)

        def granted(g):
            return f"{g.op},{g.source},{g.target},{g.state},{g.begun},{o(g.ended)}"

        try:
            if message.startswith("refusal:"):
                a = shard.parse_refusal(int(message.split(":")[1]), body)
                if a is None:
                    return "none"
                if a.kind == "closed":
                    return f"closed {a.delay_ms}"
                return f"moved {a.version}" + (f" {a.hint}" if a.hint else "")
            if message == "start-reply":
                return shard._R(body).bytes().hex()
            if message == "keeper-status":
                s = shard.decode_keeper_status(body)
                cur = granted(s.current) if s.current else "-"
                return f"current={cur};last={s.last_ended};changes=" + ";".join(granted(g) for g in s.changes)
            if message == "shard-status":
                s = shard.decode_shard_status(body)
                ch = "-"
                if (c := s.change) is not None:
                    side = "source" if c.source else "target"
                    ch = ",".join([side, o(c.op), c.request.hex(), c.step, str(c.round), shard.span(c.lo, c.hi), c.peer, str(c.delta), str(int(c.stalled)), str(c.closed_ms), str(c.reopenings), str(c.pages)])
                return f"change={ch};outcomes=" + ";".join(f"{r.hex()},{o(op)},{res}" for r, op, res in s.outcomes)
            if message == "inspect":
                v = shard.decode_shard_view(body)
                rs = ",".join(f"{shard.span(r.lo, r.hi)}:{r.state}:{int(r.held)}:{r.version}:{o(r.rows)}:{o(r.bytes)}" for r in v.ranges)
                ch = "-"
                if (c := v.change) is not None:
                    side = "source" if c.source else "target"
                    ch = ",".join([side, o(c.op), c.step, c.kind, shard.span(c.lo, c.hi), c.peer, str(c.round), str(c.sealed)])
                return f"held={int(v.held)};version={v.version};seen={v.seen};ended={v.ended};ranges={rs};change={ch}"
            if message == "entry":
                e = kv.decode_mapped_entry(body)
                return "invalid" if e is None else f"{e.version},{o(e.expires_at)},{e.value.decode()}"
            if message == "listing":
                listing = kv.decode_listing(body)
                if listing is None:
                    return "invalid"
                return ",".join(shard.span(lo, hi) for lo, hi in listing[0]) + ";" + ",".join(k.decode() for k in listing[1])
            if message == "version":
                v = Reader(body).u64()
                return "invalid" if v is None else str(v)
        except shard.ShardError as e:
            self.assertEqual(e.kind, "invalid")
            return "invalid"
        return None

    def encoded(self, message, value):
        if message == "keeper-setup":
            n, cls = value.split(",")
            return Writer().u64(int(n)).bytes(cls.encode()).finish()
        if message == "ask":
            f = value.split(" ")
            lo, hi = span(f[1])
            return shard.encode_ask(lo, hi, at=int(f[3], 16)) if f[0] == "split" else shard.encode_ask(lo, hi, keep=f[2])
        if message == "cancel":
            op, req = value.split(",")
            return Writer().u64(int(op)).bytes(bytes.fromhex(req)).finish()
        return None

    def test_wire_vectors(self):
        firsts, read = set(), 0
        for line in vectors("shard/wire-vectors.txt"):
            message, body, want = line.split("|")
            got = self.decoded(message, bytes.fromhex(body))
            if got is not None:
                read += 1
                self.assertEqual(got, want, line)
            elif message not in firsts and (b := self.encoded(message, want)) is not None:
                firsts.add(message)
                self.assertEqual(b.hex(), body, line)
        self.assertEqual(len(firsts), 3)
        self.assertGreater(read, 30)

    def test_client_vectors_admin_and_hint(self):
        admins = hints = 0
        for line in vectors("shard/client-vectors.txt"):
            f = line.split("|")
            if f[0] == "admin":
                admins += 1
                self.assertEqual(shard.answer_error(int(f[1]), f[2].encode()).kind, f[3], line)
            elif f[0] == "hint":
                hints += 1
                self.assertEqual(shard.follows_hint(USERS, f[1], f[2]), f[3] == "follow", line)
        self.assertTrue(admins and hints)

    def views(self, s):
        out = []
        for sh in s.split(";"):
            if sh == "!":
                out.append(None)
                continue
            ended = 0
            if sh.startswith("@"):  # "@N ": the highest op the shard ended
                n, _, sh = sh[1:].partition(" ")
                ended = int(n)
            held = not sh.startswith("~")
            sh = sh.lstrip("~")
            ranges, _, change = sh.partition("/")
            v = shard.ShardView(held, 1, 0, ended)
            if ranges != "-":
                for r in ranges.split(","):
                    sp, state = r.split(":")
                    lo, hi = span(sp)
                    # "*": it has rows; "?": not counted; else none.
                    rows = {"*": 1, "?": None}.get(state[-1], 0)
                    state = state.rstrip("*?")
                    v.ranges.append(shard.RangeView(lo, hi, "serving" if state == "held" else state, held=state == "held", rows=rows))
            if change:
                f = change.split(":")
                lo, hi = span(f[3])
                # A field "rN" past the peer gives the round (1 if none).
                rnd = next((int(x[1:]) for x in f[5:] if x.startswith("r")), 1)
                sealed = int(f[5]) if len(f) > 5 and not f[5].startswith("r") else 0
                v.change = shard.ChangeView(
                    f[0] == "src", None if f[1] == "-" else int(f[1]), f[2], "", lo, hi, "" if f[4] == "-" else M.shard(int(f[4])), round=rnd, sealed=sealed
                )
            out.append(v)
        return out

    def report_of(self, f):
        """What check read (highest|shards|map|keeper), analyzed."""
        highest = None if f[0] == "-" else int(f[0])
        m = None
        if f[2] != "!":
            m = directory.Map(1, [directory.Entry(*span(e.split(":")[0]), M.shard(int(e.split(":")[1])), 1) for e in f[2].split(",")])
        keeper = None
        if f[3] != "!":
            grant, last = f[3].split("/")
            current = None
            if grant != "-":
                # "op:source", or "op:source:target".
                op, s, *t = grant.split(":")
                current = shard.Granted(int(op), M.shard(int(s)), M.shard(int(t[0])) if t else "", "", 0, None)
            keeper = shard.KeeperStatus(current, int(last), [])
        shards = self.views(f[1])
        return shard.Report(highest, shard.analyze(M, highest, shards, keeper, m), shards, keeper, m)

    def test_report_vectors(self):
        seen = 0
        for line in vectors("shard/report-vectors.txt"):
            f = line.split("|")
            seen += 1
            report = self.report_of(f)
            highest, lines = report.highest, report.lines
            got = ("clean" if shard.report_clean(highest, lines) else "unclean", ";".join(str(x) for x in lines))
            self.assertEqual(got, (f[4], f[5]), line)
        self.assertGreater(seen, 10)

    def test_repair_vectors(self):
        seen = 0
        for line in vectors("shard/repair-vectors.txt"):
            f = line.split("|")
            seen += 1
            try:
                steps = shard.repair_plan(M, self.report_of(f))
                got = ";".join(str(x) for x in steps)
                for x in steps:
                    self.assertEqual(shard.encode_step(x) is None, x.kind in ("raise", "abandon"), line)
            except shard.ShardError as e:
                self.assertEqual(e.kind, "refused", line)
                got = "refused"
            self.assertEqual(got, f[4], line)
        self.assertGreater(seen, 20)

    def test_repair_behind_vectors(self):
        # A repair refuses before its first step what it cannot compare, clean
        # or not.
        seen = 0
        for line in vectors("shard/repair-behind-vectors.txt"):
            f = line.split("|")
            seen += 1
            report = self.report_of(f)
            found = shard._left_behind(M, report, shard.repair_plan(M, report))
            got = "goes on"
            if found is not None:
                n, (lo, hi), to = found
                got = f"{n} {lo:x}-{'max' if hi is None else format(hi, 'x')} {to}"
            self.assertEqual(got, f[4], line)
            applied = []
            if f[4] == "goes on":
                shard._repair_run(M, lambda: report, applied.append, lambda: False)
                continue
            with self.assertRaises(shard.ShardError) as e:
                shard._repair_run(M, lambda: report, applied.append, lambda: False)
            self.assertEqual((e.exception.kind, applied), ("refused", []), line)
            self.assertIn("does not compare them: run the repair of the Rust", str(e.exception))
        self.assertEqual(seen, 11)

    def test_repair_loop_on_a_clean_report(self):
        # The repair's loop over a fake io: reports given in turn, steps
        # recorded.
        # Clean: a copy in progress, the keeper granting, its target holding
        # a copy (#835); its plan acts.
        acting = "1|0-8000000000000000:serving,8000000000000000-max:serving/src:6:copying:8000000000000000-max:1;8000000000000000-max:incoming/tgt:6:incoming:8000000000000000-max:0:0|0-max:0|6:0/5"
        # Clean, nothing in progress: its plan raises the counters only.
        raise_only = "1|0-8000000000000000:serving;8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1"
        # Clean, a shard not held: its plan is refused.
        refused = "1|0-8000000000000000:serving;~8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1"
        report = lambda l: self.report_of(l.split("|"))  # noqa: E731

        def run(lines, plan_error=None):
            reports, applied = [report(l) for l in lines], []

            def plan(names, r):
                raise plan_error

            last = shard._repair_run(M, lambda: reports.pop(0), lambda s: applied.append(str(s)), lambda: False, plan if plan_error else None)
            return last, applied, reports

        for l in (acting, raise_only, refused):
            self.assertTrue(report(l).clean, l)
        # An acting plan is applied, then the next report, raise only, returned.
        last, applied, left = run([acting, raise_only])
        self.assertEqual(applied, ["raise op=6 shard=2", "adopt 0 6 forget", "aside 1 8000000000000000-max end 6"])
        self.assertEqual(left, [])
        self.assertIsNone(last.shards[1].change)
        # Raise only: applied once, and the report read again after it.
        _, applied, left = run([raise_only, raise_only])
        self.assertEqual((applied, left), (["raise op=1 shard=2"], []))
        # What happened meanwhile is in it, and the repair goes on.
        _, applied, left = run([raise_only, acting, raise_only])
        self.assertEqual((";".join(applied), left), ("raise op=1 shard=2;raise op=6 shard=2;adopt 0 6 forget;aside 1 8000000000000000-max end 6", []))
        # A refused plan: returned, nothing applied.
        last, applied, _ = run([refused])
        self.assertEqual(applied, [])
        self.assertFalse(last.shards[1].held)
        # Any other plan error is raised (#850), not taken for a clean map.
        for e in (shard.ShardError("invalid", "bad"), shard.ShardError("storage", "corrupt"), TypeError("a bug")):
            with self.assertRaises(type(e)) as got:
                run([raise_only], e)
            self.assertIs(got.exception, e)
        # Unclean, a refused plan is raised as before.
        with self.assertRaises(shard.ShardError) as got:
            run(["-|0-8000000000000000:serving;8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1"])
        self.assertEqual(got.exception.kind, "refused")

    def test_wire_vectors_repair_calls(self):
        # The bytes a shard and the keeper read: each valid line starts with
        # what this client writes; bytes after it are a later version's.
        seen = 0
        for line in vectors("shard/wire-vectors.txt"):
            message, body, want = line.split("|")
            if message not in ("repair", "keeper-raise") or want == "invalid":
                continue
            seen += 1
            f = want.split(" ")
            if message == "keeper-raise":
                op, n = want.split(",")
                wrote = Writer().u64(int(op)).u64(int(n)).finish()
            elif f[0] == "adopt":
                how = "commit" if f[3] == "committed" else f[3]
                wrote = shard.encode_step(shard.Step("adopt", op=int(f[2]), how=how, version=int(f[4]) if how == "commit" else 0))
                if how != "commit":
                    wrote = wrote[:-8]  # the map's version, which the line does not decode
            else:
                lo, hi = span(f[2]) if f[0] != "end-target" else (0, None)
                op = int(f[4]) if f[0] in ("aside", "open") else int(f[2]) if f[0] == "end-target" else 0
                version = int(f[5][1:]) if f[0] == "open" else 0
                wrote = shard.encode_step(shard.Step(f[0], lo=lo, hi=hi, op=op, version=version))
            self.assertTrue(body.startswith(wrote.hex()), f"{line}: wrote {wrote.hex()}")
        self.assertGreaterEqual(seen, 8)
        with self.assertRaises(ValueError):
            shard.encode_step(shard.Step("adopt", how="keep"))

    def test_boundary_step_and_names(self):
        def entries(s):
            return directory.Map(1, [directory.Entry(*span(e.split(":")[0]), f"kv/m.{e.split(':')[1]}", 1) for e in s.split(",")])

        three = entries("0-40:0,40-80:1,80-max:2")
        self.assertEqual(shard.boundary_step(three, None, 0, 0x40), ("done",))
        self.assertEqual(shard.boundary_step(three, None, 0, 0x20), ("split", 0, 0x20))
        self.assertEqual(shard.boundary_step(three, None, 0, 0x60), ("split", 0x40, 0x60))
        self.assertEqual(shard.boundary_step(three, None, 0, 0x80), ("merge", 0x40, "left"))
        self.assertEqual(shard.boundary_step(entries("0-20:0,20-40:3,40-80:1,80-max:2"), ("kv/m.0", "kv/m.3"), 0, 0x20), ("merge", 0x20, "right"))
        for lo, at, kind in ((0, 0x81, "invalid"), (0x80, 0x90, "invalid"), (5, 0x90, "refused")):
            with self.assertRaises(shard.ShardError) as cm:
                shard.boundary_step(three, None, lo, at)
            self.assertEqual(cm.exception.kind, kind)
        for address, want in (("kv/users.0", 0), ("kv/users.012", None), ("kv/users.", None), ("kv/users.١", None), ("kv/users.9223372036854775808", None), ("kv/people.1", None)):
            self.assertEqual(USERS.shard_number(address), want, address)
        for names in (shard.Names("kv", "Users"), shard.Names("k/v", "users"), shard.Names("kv", "users\n")):
            with self.assertRaises(shard.ShardError):
                names.validate()


# --------------------------------------------------------------- mapped kv


class FakeIo:
    """A clock that moves only when the client sleeps, over a map of two
    shards at version 2."""

    def __init__(self, m=None):
        self.now, self.slept, self.lookups = 0, [], 0
        self.m = m or directory.Map(2, [directory.Entry(0, 1 << 63, "kv/users.0", 2), directory.Entry(1 << 63, None, "kv/users.1", 2)])

    def io(self):
        def sleep(ms):
            self.slept.append(ms)
            self.now += ms

        def lookup(p):
            self.lookups += 1
            return self.m.lookup(p), self.m.version

        def entries():
            self.lookups += 1
            return self.m

        return shard.Io(lambda: self.now, sleep, lambda: 7, lookup, entries)


class MappedKv(unittest.TestCase):
    def test_last_answered_names_the_shard_and_its_version(self):
        # A refusal first (moved, with the hint), then the shard that served
        # it, with its version header; a shard before 0.16.1 sends none.
        for header, want in (([("wasmkeep-shard-version", "7")], 7), ([], None)):

            def answer(a, r, n, header=header):
                if n == 1:
                    return Response(409, moved(9, "kv/users.3"))
                return Response(200, Writer().u64(1).finish(), header)

            host(answer)
            c = kv.MapClient("kv", "users", route=shard.Shape(2), io=FakeIo().io())
            self.assertIsNone(c.last_answered())
            c.put("user:42", "v")
            self.assertEqual(c.last_answered(), kv.Answered("kv/users.3", want))

    def test_client_vectors_key_requests(self):
        seen = 0
        for line in vectors("shard/client-vectors.txt"):
            f = line.split("|")
            if f[0] != "kv":
                continue
            seen += 1
            body = bytes.fromhex(f[3][4:]) if f[3].startswith("hex:") else f[3].encode()
            for route in (shard.Directory(), shard.Shape(2), shard.Snapshot(FakeIo().m)):
                fio = FakeIo()

                def answer(a, r, n):
                    self.assertEqual(dict(r.headers).get("x-wasmkeep-shard-hint"), "1")
                    if n == 1:
                        return Response(int(f[2]), body)
                    return Response(200, Writer().u64(5).u64(0).bytes(b"v").finish() if f[1] == "get" else Writer().u64(1).finish())

                calls = host(answer)
                c = kv.MapClient("kv", "users", route=route, io=fio.io())
                outcome = "served"
                try:
                    if f[1] == "get":
                        outcome = "served" if c.get("user:42") is not None else "absent"
                    elif f[1] == "put":
                        c.put("user:42", "v")
                    else:
                        c.delete("user:42")
                except kv.KvError as e:
                    outcome = e.kind
                if f[4] in ("follow", "wait"):
                    self.assertEqual((len(calls), outcome), (2, "served"), line)
                    if f[4] == "wait":
                        self.assertEqual(len(fio.slept), 1, line)
                    if "6b762f75736572732e33" in f[3]:
                        self.assertEqual(calls[1][0], "kv/users.3", line)
                else:
                    self.assertEqual(len(calls), 1, f"{line}: retried")
                    self.assertEqual(outcome, f[4], line)
        self.assertGreater(seen, 10)

    def test_client_vectors_retry_budget(self):
        # A request is never sent again once its retry time is spent,
        # whatever the refusal, and is then "closed". Shape(2) over the
        # two-shard map; the clock moves by sleeps and by what an attempt takes.
        seen = 0
        for line in vectors("shard/client-vectors.txt"):
            f = line.split("|")
            if f[0] != "budget":
                continue
            seen += 1
            fio = FakeIo()
            replies = [r for r in f[2].split(";") if r]

            def answer(a, r, n, fio=fio, replies=replies):
                if not replies:
                    return Response(200, Writer().u64(1).finish())
                reply, _, took = replies.pop(0).partition("+")
                fio.now += int(took or 0)
                p = reply.split(":")
                if p[0] == "closed":
                    return Response(503, Writer().bytes(b"closed").u64(int(p[1])).finish())
                return Response(409, moved(int(p[1]), p[2] if len(p) > 2 else None))

            calls = host(answer)
            try:
                kv.MapClient("kv", "users", route=shard.Shape(2), retry_for_ms=int(f[1]), io=fio.io()).put("k", "v")
                outcome = "served"
            except kv.KvError as e:
                self.assertEqual(e.kind, "closed", line)
                outcome = "closed"
            self.assertEqual((str(len(calls)), outcome), (f[3], f[4]), line)
        self.assertGreaterEqual(seen, 6)

    def test_refusal_loop(self):
        # The hint is followed once per request; a second one is not.
        fio = FakeIo()
        calls = host(lambda a, r, n: Response(409, moved(9, "kv/users.7")) if n < 3 else Response(200, Writer().u64(3).finish()))
        self.assertEqual(kv.MapClient("kv", "users", route=shard.Shape(2), io=fio.io()).put("a", "v"), 3)
        self.assertEqual(calls[1][0], "kv/users.7")
        self.assertNotEqual(calls[2][0], "kv/users.7")
        self.assertEqual(fio.lookups, 1)

        # Closed for the whole retry time: "closed", each wait capped.
        fio = FakeIo()
        closed = Writer().bytes(b"closed").u64(50).finish()
        calls = host(lambda a, r, n: Response(503, closed))
        with self.assertRaises(kv.KvError) as cm:
            kv.MapClient("kv", "users", retry_for_ms=1000, io=fio.io()).get("a")
        self.assertEqual(cm.exception.kind, "closed")
        self.assertEqual(fio.now, 1000)
        self.assertTrue(len(calls) >= 3 and max(fio.slept) <= 800)

        # A moved no newer than the map just read waits before reading again.
        fio = FakeIo()
        host(lambda a, r, n: Response(409, moved(2)) if n == 1 else Response(404, b"no such key"))
        self.assertIsNone(kv.MapClient("kv", "users", io=fio.io()).get("a"))
        self.assertEqual(len(fio.slept), 1)

        # A failed call is never sent again, whatever the method.
        for op in ("get", "put", "delete"):
            calls = host(lambda a, r, n: (_ for _ in ()).throw(fail("timeout")))
            c = kv.MapClient("kv", "users", io=FakeIo().io())
            with self.assertRaises(kv.KvError) as cm:
                {"get": lambda: c.get("a"), "put": lambda: c.put("a", "v"), "delete": lambda: c.delete("a")}[op]()
            self.assertEqual((cm.exception.kind, len(calls)), ("call", 1), op)

        # A map naming an actor that is not a shard of this map: sent nowhere.
        calls = host(lambda a, r, n: Response(200))
        fio = FakeIo(directory.Map(1, [directory.Entry(0, None, "other/users.0", 1)]))
        with self.assertRaises(kv.KvError) as cm:
            kv.MapClient("kv", "users", io=fio.io()).get("a")
        self.assertEqual((cm.exception.kind, len(calls)), ("call", 0))

    def test_list_waits_until_the_ranges_cover_the_map_once(self):
        fio = FakeIo()

        def answer(a, r, n):
            keys = Writer().u64(1).bytes(b"k" + a[-1:].encode()).finish()
            w = Writer().u64(1)
            if a == "kv/users.0":
                w.u64(0).u64(1).u64(1 << 63)
            elif n <= 2:
                w.u64((1 << 63) + 1).u64(0).u64(0)  # still moving
            else:
                w.u64(1 << 63).u64(0).u64(0)
            return Response(200, w.bytes(keys).finish())

        calls = host(answer)
        host_stub.batches.clear()
        self.assertEqual(kv.MapClient("kv", "users", io=fio.io()).list("k", limit=10), [b"k0", b"k1"])
        self.assertEqual(host_stub.batches, [2, 2])  # both shards at once, twice
        self.assertEqual((len(calls), len(fio.slept)), (4, 1))



# ---------------------------------------------------------------------- room


class Room(unittest.TestCase):
    def test_the_rooms_bytes(self):
        v = [bytes.fromhex(line) for line in vectors("broadcast/unicode-vectors.txt")]
        answers = {"publish": v[1], "history": v[3], "history-json": v[5], "poke": b""}
        calls = host(lambda a, r, n: Response(200, answers[r.path.rsplit("/", 1)[1]]))
        c, start = room.Client("room/lobby"), room.Position(1, 0)
        sent = [room.Publish("plain", "x"), room.Publish("\ufeffbody", "\ufeffx")]
        at = [room.Position(1, 1), room.Position(1, 2)]
        self.assertEqual(c.publish(sent), at)
        kept = [room.Message(p, 0, m.id, m.body) for p, m in zip(at, sent)]
        self.assertEqual(c.history(start), room.History(at[1], None, None, False, kept))
        self.assertEqual(c.history_json(start), v[5])
        self.assertEqual([x[4] for x in calls], [v[0], Writer().u64(1).finish(), v[2], v[4]])
        self.assertEqual([x[0] for x in calls[:2]], ["room/lobby", "pusher/lobby"])

    def test_a_poke_is_tried_three_times_and_never_fails_the_publish(self):
        body = Writer().u64(1).u64(1).u64(5).u64(1).finish()
        calls = host(lambda a, r, n: Response(200, body) if a == "room/a" else respond(fail("timeout", None)))
        self.assertEqual(room.Client("room/a", "push/me").publish(["hello"]), [room.Position(1, 5)])
        self.assertEqual([x[0] for x in calls], ["room/a"] + ["push/me"] * 3)

    def test_errors(self):
        c = room.Client("room/a")
        for answer, status, text in (
            (Response(400, b"invalid publish"), 400, "room answered 400"),
            (Response(200, b"\0" * 9), None, "invalid room protocol"),
        ):
            host(lambda a, r, n: answer)
            with self.assertRaises(room.RoomError) as cm:
                c.history()
            self.assertEqual((cm.exception.status, str(cm.exception)), (status, text))
        host(lambda a, r, n: respond(fail("timeout", None)))
        self.assertRaisesRegex(room.CallFailed, "^call to room/a timed out$", c.publish, ["a"])


if __name__ == "__main__":
    unittest.main()
