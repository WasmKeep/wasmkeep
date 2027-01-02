"""One client and one answer contract for all comparison targets."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from http.client import HTTPConnection, HTTPException
import json
import math
import statistics
import subprocess
import time

from ledger_check import check
from restart import ask


def require(ok, reason="bad answer"):
    if not ok:
        raise ValueError(reason)


@dataclass(frozen=True)
class Gateway:
    port: int
    token: str = field(repr=False)


@dataclass(frozen=True)
class Ingress:
    port: int


def post(port, path, data):
    conn = HTTPConnection("127.0.0.1", port, timeout=30)
    try:
        conn.request("POST", "/" + path, json.dumps(data), {"content-type": "application/json"})
        response = conn.getresponse()
        body = response.read()
        return response.status, json.loads(body) if 200 <= response.status < 300 else None
    finally:
        conn.close()


def request(port, path, method="GET"):
    if isinstance(port, Ingress):
        _, actor, action = path.split("/")
        write = method == "POST"
        handler = "increment" if write else "read"
        status, answer = post(port.port, f"ledger/{actor}/{handler}",
                              action.split("=")[1] if write else None)
        return status, str(answer).strip()
    if not isinstance(port, Gateway):
        return ask(port, method, "actor/" + path)
    _, actor, action = path.split("/")
    write = method == "POST"
    args = [action.split("=")[1]] if write else [action == "probe"]
    endpoint = "increment" if write else "read"
    url = (f"/gateway/ledger/action/{endpoint}?rvt-namespace=default&rvt-method=getOrCreate"
           f"&rvt-runner=default&rvt-key={actor}&rvt-crash-policy=sleep")
    conn = HTTPConnection("127.0.0.1", port.port, timeout=30)
    try:
        conn.request("POST", url, json.dumps({"args": args}), {
            "content-type": "application/json", "x-rivet-encoding": "json",
            "x-rivet-token": port.token})
        response = conn.getresponse()
        body = response.read()
        if response.status != 200:
            return response.status, ""
        return 200, str(json.loads(body)["output"]).strip()
    finally:
        conn.close()


def get(port, path, method="GET"):
    status, body = request(port, path, method)
    require(status == 200, "request failed")
    return body


def write(port, actor, token):
    answer = get(port, f"ledger/{actor}/op?id={token}", "POST")
    require(answer.isascii() and answer.isdecimal() and int(answer) > 0)
    return int(answer)


def audit(acks, bodies):
    """Compare exact IDs and positions. Never let a later write hide a hole."""
    sent, acked, exports = {}, {}, {}
    for actor, token, seq in acks:
        require(token not in sent, "duplicate acknowledgement")
        sent[token] = actor
        acked[token] = actor, {seq}
    for actor, body in bodies.items():
        rows = []
        for line in body.splitlines():
            seq, token = line.split()
            require(seq.isascii() and seq.isdecimal() and 0 < int(seq) <= len(acks), "invalid ledger")
            rows.append((int(seq), token))
        exports[actor] = rows
    summary, problems = check(sent, acked, exports)
    require(not summary["acknowledged_missing"], "lost acknowledged write")
    require(not problems and acks, "invalid ledger")
    for rows in exports.values():
        require(rows == sorted(rows), "invalid ledger")


def drive(binary, cfg, port=None, rivet=False, restate=False):
    """No port starts an empty server in ledgerload. Nothing goes to disk."""
    args = [binary, "measure", "--clients", str(cfg["clients"]), "--actors", str(cfg["actors"])]
    if "seconds" in cfg:
        args += ["--seconds", str(cfg["seconds"])]
    env = {}
    if isinstance(port, Ingress):
        restate, port = True, port.port
    if restate:
        args.append("--restate")
    if isinstance(port, Gateway):
        rivet, env["RIVET_TOKEN"], port = True, port.token, port.port
    if rivet:
        args.append("--rivet")
        env.setdefault("RIVET_TOKEN", "x" * 64)
    if port is not None:
        args += ["--port", str(port)]
    raw = subprocess.check_output(args, env=env, text=True, timeout=180, stderr=subprocess.DEVNULL)
    elapsed, *records = raw.splitlines()
    elapsed = int(elapsed)
    count = len(records) if "seconds" in cfg else cfg["actors"]
    require(len(records) == count >= cfg["clients"] and elapsed > 0, "incomplete load")
    answers, times = {}, []
    for record in records:
        actor, token, ns, body = json.loads(record)
        require(token not in answers and 0 < ns <= elapsed, "invalid load")
        if rivet:
            body = str(json.loads(body)["output"])
        answers[token] = actor, body.strip()
        times.append(ns)
    times.sort()
    metrics = dict(rps=count * 1e9 / elapsed, p50_ns=statistics.median(times),
                   p99_ns=times[math.ceil(.99 * count) - 1])
    return metrics, answers


def capacity(binary, cfg):
    formats = [{}, {"rivet": True}]
    if "seconds" in cfg:
        formats.append({"restate": True})
    return min(drive(binary, cfg, **fmt)[0]["rps"] for fmt in formats)


def counter(pool, port, cfg, binary, refused):
    names = [f"a{i}" for i in range(cfg["actors"])]

    acks = list(pool.map(lambda a: first_write(port, a, refused), names))
    metrics, answers = drive(binary, cfg, port)
    # The numbers have no gap: one would be a write without an answer.
    for i in range(len(answers)):
        token = f"w{i}"
        require(token in answers, "incomplete load")
        actor, seq = answers[token]
        require(actor == names[i % len(names)] and seq.isascii() and seq.isdecimal() and int(seq) > 0)
        acks.append((actor, token, int(seq)))
    audit(acks, {a: get(port, f"ledger/{a}/export") for a in names})
    return metrics


def first_write(port, actor, refused):
    """Create an actor with one write, outside the measured part. A refused one
    is sent again with the same ID. Count each refusal as it happens so a
    failed setup or a later error cannot lose the count."""
    for _ in range(5):
        status, body = request(port, f"ledger/{actor}/op?id={actor}", "POST")
        if status == 200:
            require(body.isascii() and body.isdecimal() and int(body) > 0)
            return actor, actor, int(body)
        refused.append(actor)
        time.sleep(.5)
    raise ValueError("request failed")


def seed(pool, port, count, refused):
    names = [f"a{i}" for i in range(count)]

    def prepare(a):
        ack = first_write(port, a, refused)
        require(get(port, f"ledger/{a}/probe") == f"cold\n1 {a}")
        require(get(port, f"ledger/{a}/probe") == f"warm\n1 {a}")
        return ack
    return list(pool.map(prepare, names))


def cold(body):
    mark, sep, rows = body.partition("\n")
    require(mark == "cold", "actor still warm")
    return rows if sep else ""


def wake(pool, port, cfg, binary, refused):
    acks = seed(pool, port, cfg["actors"], refused)
    time.sleep(cfg["idle"])
    metrics, answers = drive(binary, cfg, port)
    bodies = {}
    for name, _, _ in acks:
        actor, body = answers[name]
        require(name == actor)
        bodies[name] = cold(body)
    audit(acks, bodies)
    return metrics


def failover(pool, nodes, peers, acks):
    # Restate has no in-memory actor mark. Check the victim's invocation
    # count instead, including the last writes through the peers.
    restate = isinstance(peers[0], Ingress)
    action = "export" if restate else "probe"
    prefix = "" if restate else "warm\n"
    if restate:
        completed = nodes.completed()
    names = [a for a, _, _ in acks]
    for port in peers:
        for a in names:
            require(get(port, f"ledger/{a}/{action}") == f"{prefix}1 {a}", "wrong owner")

    # The seed gave the victim sole ownership. These are the writes that
    # exercise the three-node acknowledgement policy, right up to the kill.
    def before(i):
        a = names[i]
        token = f"before{i}"
        return a, token, write(peers[i % len(peers)], a, token)

    acks.extend(pool.map(before, range(len(names))))
    if restate:
        require(nodes.completed() == completed + (len(peers) + 1) * len(names), "wrong owner")
    start = nodes.kill_owner()

    def recover(i):
        a = names[i]
        while time.monotonic_ns() - start < 120_000_000_000:
            port = peers[i % len(peers)]
            try:
                status, body = request(port, f"ledger/{a}/{action}")
            except (OSError, HTTPException):
                status = 0
            if status == 200:
                return a, body if restate else cold(body), time.monotonic_ns() - start
            i += 1
            time.sleep(.1)
        raise ValueError("takeover timed out")

    answers = list(pool.map(recover, range(len(names))))
    elapsed = max(t for _, _, t in answers)
    require(elapsed < 120_000_000_000, "takeover timed out")
    audit(acks, {a: rows for a, rows, _ in answers})
    for i, a in enumerate(names):
        token = f"after{i}"
        acks.append((a, token, write(peers[i % len(peers)], a, token)))
    for port in peers:
        audit(acks, {a: get(port, f"ledger/{a}/export") for a in names})
    return elapsed


def deliveries(raw, stored, sockets, messages):
    """Read roomload's per-socket and per-message records in memory."""
    lines = iter(raw.splitlines())
    require(next(lines, None) == "roomload 1")
    meta, times, clients, upgraded = {}, [], 0, False
    for line in lines:
        kind, *fields = line.split()
        if kind == "meta":
            key, value = fields
            require(key not in meta)
            meta[key] = int(value)
        elif kind == "handshake":
            require(not upgraded and fields == ["101", str(sockets)])
            upgraded = True
        elif kind == "socket":
            require(list(map(int, fields)) == [1, messages, messages, 0, 0, 0, 0, 0],
                    "missing or duplicate delivery")
            clients += 1
        elif kind == "seq":
            seq, sent, first, last, received = map(int, fields)
            require(seq == len(times) + 1 and received == sockets and 0 < sent <= first <= last)
            times.append((sent, last - sent))
        else:
            raise ValueError("bad room record")
    require(upgraded and clients == sockets and len(times) == messages)
    for k, v in dict(sockets_connected=sockets, senders=1, sent=messages, acked=messages,
                     skipped=0, overflow=0, late_start=0).items():
        require(meta.get(k) == v, "incomplete room")
    # Match every stored message to the writer, index and original send time.
    expected = [f"{i + 1} " + f"p0 s0 i{i} t{sent} ".ljust(200, "x")
                for i, (sent, _) in enumerate(times)]
    require(stored.splitlines() == expected, "wrong stored messages")
    return max(latency for _, latency in times)


def room(port, cfg, binary):
    path = "room/durable-test"
    raw = subprocess.check_output([
        binary, "run", "--url", f"ws://127.0.0.1:{port}/actor/{path}",
        "--sockets", str(cfg["sockets"]), "--senders", "1", "--payload", "200",
        "--duration", str(cfg["seconds"]), "--rate", str(cfg["rate"]),
        "--ramp", str(cfg["ramp"]), "--drain", "2", "--verify-frames", "--out", "/dev/stdout",
    ], text=True, timeout=cfg["seconds"] + 60, stderr=subprocess.DEVNULL)
    return deliveries(raw, get(port, f"{path}/export"), cfg["sockets"], cfg["seconds"] * cfg["rate"])


def run(case, cfg, nodes, refused):
    port, _ = nodes.start()
    if case == "room":
        return dict(ns=room(port, cfg, nodes.bin / 'roomload'))
    with ThreadPoolExecutor(max_workers=cfg["clients"]) as pool:
        if case in ("hot", "many"):
            return counter(pool, port, cfg, nodes.bin / "ledgerload", refused)
        if case == "wake":
            return wake(pool, port, cfg, nodes.bin / "ledgerload", refused)
        require(case == "failover")
        if isinstance(port, Ingress):
            names = nodes.owned_names(port, cfg["actors"])
            acks = list(pool.map(lambda a: first_write(port, a, refused), names))
        else:
            acks = seed(pool, port, cfg["actors"], refused)
        peers = nodes.join_pair()
        return dict(ns=failover(pool, nodes, peers, acks))
