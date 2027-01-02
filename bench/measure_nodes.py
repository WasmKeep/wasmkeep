"""Launch only local child processes. Each trial gets empty state."""
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import subprocess
import tempfile
import time
from urllib.parse import urlsplit

from measure_load import Gateway, Ingress, get, post, request, require, write
from restart import ask, free_port

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
SETTINGS = json.loads((HERE / "measure/settings.json").read_text())
GUESTS = ROOT / "target/measure-guests/wasm32-wasip2/release"
NULL = subprocess.DEVNULL
APP = "measure/main"
WRITES = {"wasmkeep-bucket": "strict", "wasmkeep-gated": "gated"}


def native():
    binaries = list((HERE / "workerd/node_modules/@cloudflare").glob("workerd-*/bin/workerd"))
    require(len(binaries) == 1, "need one native workerd")
    return binaries[0]


def engine():
    return HERE / "rivet/node_modules/@rivetkit/engine-cli-linux-x64-musl/rivet-engine"


def restate():
    return HERE / "restate/node_modules/@restatedev/restate-server-linux-x64/bin/restate-server"


def celld():
    return ROOT / "target/celld" / ("v" + SETTINGS["celld"]) / "celld"


def versions(smoke, products):
    binary = ROOT / ("target/debug" if smoke else "target/release")
    wk = subprocess.check_output([binary / "wasmkeep", "--version"], text=True).strip()
    require(re.fullmatch(r"wasmkeep \d+\.\d+\.\d+(?:\+[0-9a-f]{12,})?", wk), "wrong build")
    result = {"wasmkeep": wk.split()[1].split("+")[0]}

    def installed(name, package):
        base = HERE / name
        pin = json.loads((base / "package.json").read_text())["dependencies"][package]
        lock = json.loads((base / "package-lock.json").read_text())
        module = json.loads((base / "node_modules" / package / "package.json").read_text())
        require(pin == module["version"] == lock["packages"]["node_modules/" + package]["version"]
                and re.fullmatch(r"\d+\.\d+\.\d+", pin), "check package pins")
        return pin

    if "restate" in products:
        result["restate"] = installed("restate", "@restatedev/restate-server")
        installed("restate", "@restatedev/restate-sdk")
        require(subprocess.check_output([restate(), "--version"], text=True).strip()
                == "restate-server " + result["restate"], "wrong server")
    if "rivet" in products:
        result["rivet"] = installed("rivet", "rivetkit")
        installed("rivet", "ws")
        require(subprocess.check_output([engine(), "--version"], text=True).strip()
                == "Rivet " + result["rivet"], "wrong engine")
    if "workerd" in products:
        result["workerd"] = installed("workerd", "workerd")
        wd = subprocess.check_output([native(), "--version"], text=True)
        require(result["workerd"].split(".")[1] in wd.replace("-", ""), "wrong workerd")
    if "celld" in products:
        cd = subprocess.check_output([celld(), "--version"], text=True)
        require(SETTINGS["celld"] in cd.split() or "v" + SETTINGS["celld"] in cd.split(),
                "wrong celld")
        result["celld"] = SETTINGS["celld"]
    return result


def build(smoke):
    subprocess.run(["bash", "bench/preflight.sh", "1024" if smoke else "4096"], check=True)
    subprocess.run(["cargo", "build", "--locked", "-p", "wasmkeep-cli", "-p", "wasmkeep-roomload",
                    "-p", "wasmkeep-ledgerload", "--target-dir", "target"] + ([] if smoke else ["--release"]), check=True)
    for guest in ("ledger", "room"):
        subprocess.run(["cargo", "build", "--locked", "--release", "--target", "wasm32-wasip2",
                        "--target-dir", "target/measure-guests", "--manifest-path",
                        f"bench/{guest}/Cargo.toml"], check=True)


# Seconds without a change in Rivet's partitions. A new engine splits one
# about three times a second.
SETTLED = 6


def addr(port):
    return f"127.0.0.1:{port}"


def write_counts(port):
    status, page = ask(port, "GET", "metrics")
    require(status == 200, "wrong write mode")

    def count(name):
        values = re.findall(rf"^wasmkeep_{name}_seconds_count ([0-9]+)$", page, re.M)
        require(len(values) == 1, "wrong write mode")
        return int(values[0])

    return count("durable_write"), count("gated_answer_wait")


def placed(manifest, count):
    partitions = manifest["partitions"]
    if not partitions or manifest["stoppingWorkers"]:
        return False
    for part in partitions:
        replicas = part["replicaSet"]
        workers = {tuple(disk["worker_id"]) for disk in replicas["disks"]}
        # New partitions can have an empty alarm index. Only the disk grant
        # matters here. The actor request below tests application readiness.
        if (len(workers) != count or len(replicas["members"]) != count
                or replicas["phase"] != "Stable" or part["split"] or not part["maintainer"]):
            return False
    return True


class Nodes:
    def __init__(self, root, mode, case, smoke, env, bucket):
        self.root, self.mode, self.case = root, mode, case
        self.smoke, self.env, self.bucket = smoke, env, bucket
        self.bin = ROOT / ("target/debug" if smoke else "target/release")
        self.children = []
        self.apps = []
        self.metrics = []
        self.guest = "room" if case == "room" else "ledger"
        self.key = secrets.token_hex(32)
        self.idle = SETTINGS["wake_options"][mode.split("-")[0]] if case == "wake" else None
        if mode.startswith("celld"):
            project = root / "project"
            project.mkdir()
            shutil.copy(HERE / "measure/objects.mjs", project / "index.js")
            shutil.copy(HERE / "measure/wrangler.jsonc", project)
            subprocess.run([celld(), "deploy", project, *self.bucket_args()], env=env,
                           stdout=NULL, stderr=NULL, check=True, timeout=120)

    def bucket_args(self):
        return ["--bucket", self.bucket, "--endpoint", self.env["AWS_ENDPOINT"]]

    def launch(self):
        port = free_port()
        i = len(self.children)
        root = self.root / str(i)
        root.mkdir()
        env = self.env.copy()
        if self.mode.startswith("wasmkeep"):
            cmd = [self.bin / "wasmkeep", "serve", "--listen", addr(port),
                   "--data-dir", "data", "--cache-dir", "cache"]
            if self.case == "wake":
                cmd += ["--idle-timeout-secs", str(self.idle["--idle-timeout-secs"])]
            if self.bucket:
                internal = addr(free_port())
                self.metrics.append(free_port())
                cmd += ["--app", APP, "--bucket", self.bucket, "--node-id", f"n{i}",
                        "--metrics-listen", addr(self.metrics[-1]),
                        "--advertise", "http://" + addr(port), "--cluster-listen", internal,
                        "--cluster-advertise", "https://" + internal]
            else:
                cmd += ["--actor", f"{self.guest}={GUESTS}/{self.guest}.wasm"]
        elif self.mode.startswith("celld"):
            cmd = [celld(), *self.bucket_args(), "--listen", addr(port)]
            env.update(CELLD_WATCH=str(root / "state"), CELLD_DURABILITY=self.mode.split("-")[1])
            if self.case == "failover":
                internal = addr(free_port())
                cmd += ["--internal-listen", internal, "--advertise", internal]
            if self.case == "wake":
                env["CELLD_IDLE_EVICT_S"] = str(self.idle["CELLD_IDLE_EVICT_S"])
            if i == 0:
                env["CELLD_READY_FLEET_GATE_MS"] = "0"
        elif self.mode.startswith("workerd"):
            config = (HERE / "measure/worker.capnp").read_text().replace(":PORT", f":{port}")
            (root / "config.capnp").write_text(config)
            (root / "do").mkdir()
            shutil.copy(HERE / "measure/objects.mjs", root)
            cmd = [native(), "serve", "config.capnp", "--experimental"]
            if self.bucket:
                env.update(WORKERD_CLUSTER_KEY=self.key, WORKERD_CLUSTER_BUCKET=self.bucket)
                cmd += ["--cluster-addr", addr(free_port())]
        else:
            require(self.mode.startswith("rivet"))
            cmd = self.rivet_engine(root, port, env)
            port = Gateway(port, self.key)
        self.launch_env = env
        child = subprocess.Popen(cmd, cwd=root, env=env, stdout=NULL, stderr=NULL)
        self.children.append(child)
        return port, child

    def rivet_engine(self, root, port, env):
        peer = free_port()
        (root / "log").mkdir()
        storage = dict(log_directory="./log")
        if self.bucket:
            url = urlsplit(self.bucket)
            primary = dict(s3=dict(bucket=url.netloc, prefix=url.path.lstrip("/"),
                                   region=env["AWS_REGION"], endpoint=env["AWS_ENDPOINT"]))
            for key in ("ACCESS_KEY_ID", "SECRET_ACCESS_KEY"):
                env["RIVET__OBJECT_STORAGE__PRIMARY__S3__" + key] = env["AWS_" + key]
        else:
            (root / "store").mkdir()
            primary = dict(file_system=dict(path="./store"))
            storage["auto_provision_partitions"] = 1
        config = dict(storage=storage, object_storage=dict(primary=primary),
                      guard=dict(host="127.0.0.1", port=port),
                      api_peer=dict(host="127.0.0.1", port=peer, advertise_address=addr(peer)),
                      metrics=dict(host="127.0.0.1", port=free_port()), telemetry=dict(enabled=False))
        (root / "engine.json").write_text(json.dumps(config))
        env.update(HOME=str(root), RIVET__AUTH__ADMIN_TOKEN=self.key)
        return [engine(), "--config", "engine.json"]

    def placement(self):
        # Do not start the app while the engine is still admitting workers.
        # The app can run out of registration attempts before the first grant.
        # A new engine then splits its one partition into many, and may refuse
        # a write meanwhile. Wait until their number has stood still.
        count = len(self.children)
        partitions, since = 0, time.monotonic()
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            require(all(p.poll() is None for p in self.children), "server exited")
            try:
                result = subprocess.run([engine(), "--config", "engine.json", "storage",
                                         "partition", "show"], cwd=self.root / "0",
                                        env=self.launch_env, stdout=subprocess.PIPE,
                                        stderr=NULL, timeout=5)
                shown = json.loads(result.stdout) if result.returncode == 0 else {}
                found = len(shown.get("partitions", ()))
                if not found or found != partitions or not placed(shown, count):
                    partitions, since = found, time.monotonic()
                elif time.monotonic() - since >= SETTLED:
                    return
            except subprocess.TimeoutExpired:
                pass
            time.sleep(2 if self.bucket else 1)
        raise ValueError("storage unavailable")

    def connected(self, port):
        # A working gateway may still route to the seed app alone.
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            conn = HTTPConnection("127.0.0.1", port.port, timeout=5)
            try:
                conn.request("GET", "/pools/default/nodes?namespace=default",
                             headers={"Authorization": "Bearer " + self.key})
                response = conn.getresponse()
                if response.status == 200:
                    nodes = json.load(response)["nodes"]
                    if len({n["key"] for n in nodes if n["connected"] and not n["stopping"]}) == 3:
                        return
            except (OSError, HTTPException):
                pass
            finally:
                conn.close()
            time.sleep(.25)
        raise ValueError("applications unavailable")

    def application(self, pair):
        port, child = pair
        root = self.root / str(self.children.index(child))
        env = dict(PATH=self.env["PATH"], HOME=str(root), RIVET_TOKEN=self.key,
                   RIVET_ENDPOINT="http://" + addr(port.port),
                   SLEEP_MS=str(self.idle["sleepTimeout"] if self.case == "wake" else 30000))
        if self.case == "room":
            port = free_port()
            env["PORT"] = str(port)
        app = subprocess.Popen(["node", HERE / "rivet/server.mjs"], cwd=root, env=env,
                               stdout=NULL, stderr=NULL)
        self.apps.append(app)
        return port, child

    def ready(self, pair, path=None):
        port, child = pair
        if path is None:
            path = "room/durable-ready" if self.case == "room" else "ledger/ready/export"
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            require(child.poll() is None, "server exited")
            require(all(app.poll() is None for app in self.apps), "application exited")
            try:
                if request(port, path)[0] == 200:
                    return pair
            except OSError:
                pass
            time.sleep(.1)
        raise ValueError("server unavailable")

    def wasmkeep(self, *args):
        return subprocess.check_output([self.bin / "wasmkeep", *args, "--bucket", self.bucket],
                                       cwd=self.root, env=self.env, text=True, stderr=NULL, timeout=60)

    def deploy(self, name, writes):
        self.wasmkeep("deploy", "--no-project", "--app", APP, "--actor",
                      f"{name}={GUESTS}/{self.guest}.wasm", "--writes", f"{name}={writes}")

    def check_cluster(self, deployed):
        status = json.loads(self.wasmkeep("cluster", "status", "--json"))
        live = [n for n in status["nodes"] if n["live"]]
        expected = {f"n{i}" for i in range(len(self.children))}
        require(len(live) == len(expected) and {n["id"] for n in live} == expected
                and all(n["app"] == APP and n["tls"] for n in live), "cluster not ready")
        gated = WRITES[self.mode] == "gated"
        if gated:
            floor, = [u["floor"] for u in status["upgrade"] if u["app"] == APP]
            require(re.fullmatch(r"\d+\.\d+", floor or "")
                    and tuple(map(int, floor.split("."))) >= (0, 31)
                    and all({"history-by-record", "gated"} <= set(n["words"]) for n in live),
                    "cluster not ready")
        if deployed:
            app, = [a for a in status["apps"] if a["app"] == APP]
            # Only a plain strict class fits manifest 1. Batched and peer-held need later formats.
            require(app["manifest_format"] == (12 if gated else 1)
                    and app.get("gated", []) == ([self.guest] if gated else []), "wrong write mode")

    def check_mode(self, i, pair):
        # A separate actor per node keeps the probe local and out of the workload.
        actor = f"{self.guest}/durable-ready-{i}"
        port, _ = self.ready(pair, f"{actor}/export")
        room = self.guest == "room"
        path = f"actor/{actor}" if room else f"actor/{actor}/op?id=proof"
        writes, gates = write_counts(self.metrics[i])
        conn = HTTPConnection("127.0.0.1", port, timeout=30)
        try:
            conn.request("POST", "/" + path, b"proof" if room else None)
            response = conn.getresponse()
            require(response.status == 200 and response.read().strip() == b"1", "request failed")
        finally:
            conn.close()
        # A forwarded write would leave this node's durable count unchanged.
        expected = gates + 1 if WRITES[self.mode] == "gated" else 0
        require(write_counts(self.metrics[i]) == (writes + 1, expected), "wrong write mode")
        require(get(port, f"{actor}/export") == "1 proof", "lost acknowledged write")

    def start_wasmkeep(self):
        # A first deploy creates the floor and recorded heads. Use a different
        # class so a node still on that deploy cannot answer the mode probe.
        self.deploy("bootstrap", "strict")
        require("recorded-head format is enabled (wasmkeep-owner 2)" in
                self.wasmkeep("app", "format", "--app", APP), "cluster not ready")
        pair = self.launch()
        self.ready(pair, "bootstrap/ready/export")
        self.check_cluster(deployed=False)
        self.deploy(self.guest, WRITES[self.mode])
        self.check_cluster(deployed=True)
        self.check_mode(0, pair)
        return pair

    def start(self):
        if self.mode in WRITES:
            return self.start_wasmkeep()
        pair = self.launch()
        if isinstance(pair[0], Gateway):
            if self.bucket:
                # All disks must be present. Only the victim app may run the seed.
                self.peers = [self.launch(), self.launch()]
            self.placement()
            pair = self.application(pair)
        return self.ready(pair)

    def kill_owner(self):
        # Restate's shared HTTP/2 endpoint runs outside the server cluster.
        victims = self.children[:1]
        if self.mode != "restate-cluster":
            victims += self.apps[:1]
        require(all(p.poll() is None for p in victims), "victim exited")
        start = time.monotonic_ns()
        for p in victims:
            p.kill()
        for p in victims:
            require(p.wait(timeout=5) == -signal.SIGKILL, "kill failed")
        return start

    def check_disk(self):
        # Run outside the workload in a separate directory. Refuse an
        # in-memory development driver, even if it implements a save call.
        port, child = self.start()
        require(write(port, "check", "disk") == 1)
        self.kill_owner()
        self.apps.clear()
        self.children.clear()
        child = subprocess.Popen(child.args, cwd=self.root / "0",
                                 env=self.launch_env, stdout=NULL, stderr=NULL)
        self.children.append(child)
        pair = (port, child)
        if isinstance(port, Gateway):
            self.placement()
        if isinstance(port, (Gateway, Ingress)):
            pair = self.application(pair)
        self.ready(pair)
        require(get(port, "ledger/check/export") == "1 disk", "lost acknowledged write")

    def join_pair(self):
        if self.mode == "rivet-bucket":
            pair = [self.application(p) for p in self.peers]
            self.connected(pair[0][0])
        else:
            pair = [self.launch(), self.launch()]
        if self.mode in WRITES:
            for i, node in enumerate(pair, 1):
                self.check_mode(i, node)
            self.check_cluster(deployed=True)
            return [node[0] for node in pair]
        return [self.ready(node)[0] for node in pair]


class Restate(Nodes):
    # 1.8.2 --dump-config: bifrost.default-provider = "replicated",
    # log-server.rocksdb-disable-wal-fsync = false. A reply waits for
    # the log on one disk by default, or at least two with default-replication=2.
    def start(self):
        count = 3 if self.bucket else 1
        self.metrics = [free_port() for _ in range(count)]
        self.app_port = free_port()
        pairs = []
        for i, fabric in enumerate(self.metrics):
            root = self.root / str(i)
            root.mkdir()
            port, admin = free_port(), free_port()
            env = dict(self.env, HOME=str(root), RESTATE_DISABLE_TELEMETRY="true",
                       RESTATE_NODE_NAME=f"n{i}", RESTATE_BIND_IP="127.0.0.1",
                       RESTATE_ADVERTISED_HOST="127.0.0.1", RESTATE_BIND_PORT=str(fabric),
                       RESTATE_ADMIN__BIND_ADDRESS=addr(admin),
                       RESTATE_INGRESS__BIND_ADDRESS=addr(port))
            cmd = [restate()]
            if self.bucket:
                addresses = ["http://" + addr(p) for p in self.metrics]
                (root / "cluster.toml").write_text(
                    f"auto-provision = {str(i == 0).lower()}\n"
                    "default-replication = 2\n"
                    f"metadata-client.addresses = {json.dumps(addresses)}\n"
                    f"worker.snapshots.destination = {json.dumps(self.bucket)}\n")
                cmd += ["-c", "cluster.toml"]
            child = subprocess.Popen(cmd, cwd=root, env=env, stdout=NULL, stderr=NULL)
            self.children.append(child)
            pairs.append((Ingress(port), child))
            if i == 0:
                self.launch_env = env
                self.admin = admin
        pair = self.application(pairs[0])
        self.register()
        self.peers = [self.ready(peer) for peer in pairs[1:]]
        return self.ready(pair)

    def application(self, pair):
        env = dict(PATH=self.env["PATH"], HOME=str(self.root), PORT=str(self.app_port))
        self.apps.append(subprocess.Popen(["node", HERE / "restate/server.mjs"],
                                          cwd=self.root, env=env, stdout=NULL, stderr=NULL))
        return pair

    def register(self):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            require(all(c.poll() is None for c in self.children + self.apps), "server exited")
            try:
                if ask(self.admin, "GET", "health")[0] == 200:
                    status, deployment = post(self.admin, "deployments",
                                              {"uri": "http://" + addr(self.app_port)})
                    if status in (200, 201):
                        service, = deployment["services"]
                        require(service["name"] == "ledger" and service["ty"] == "VirtualObject")
                        return
            except (OSError, HTTPException):
                pass
            time.sleep(.2)
        raise ValueError("applications unavailable")

    def join_pair(self):
        return [node[0] for node in self.peers]

    def completed(self):
        status, page = ask(self.metrics[0], "GET", "metrics")
        require(status == 200, "cluster not ready")
        return sum(int(n) for n in re.findall(
            r'^restate_invoker_invocation_tasks_total\{[^}]*status="completed"[^}]*\} (\d+)$',
            page, re.M))

    def owned_names(self, port, count):
        # Leave partition placement at its default. Only seed keys whose
        # read ran on the server we will kill.
        names = []
        for i in range(100 * count):
            name = f"a{i}"
            before = self.completed()
            require(get(port, f"ledger/{name}/export") == "")
            if self.completed() == before + 1:
                names.append(name)
                if len(names) == count:
                    return names
        raise ValueError("wrong owner")


@contextmanager
def trial(mode, case, smoke=False, fixture=None):
    env = dict(PATH=os.environ["PATH"])
    if smoke:
        env.update(RAYON_NUM_THREADS="1", TOKIO_WORKER_THREADS="1")
    bucket = None
    if not mode.endswith("-local"):
        if fixture:
            env.update(fixture)
            bucket = "s3://measure"
        else:
            for key in ("AWS_ENDPOINT", "AWS_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
                env[key] = os.environ[key]
            bucket = os.environ["WASMKEEP_COMPARE_BUCKET"]
        url = urlsplit(env["AWS_ENDPOINT"])
        require(url.scheme in ("http", "https") and url.hostname == "127.0.0.1"
                and url.port and url.netloc == addr(url.port), "local bucket only")
        require(bucket.startswith("s3://"), "need a scratch bucket")
        env.update(AWS_ENDPOINT_URL=env["AWS_ENDPOINT"], AWS_ALLOW_HTTP="true")
        bucket = "/".join((bucket.rstrip("/"), "measure-" + secrets.token_hex(12)))
    with tempfile.TemporaryDirectory(dir=ROOT / "target") as tmp:
        group = Restate if mode.startswith("restate-") else Nodes
        nodes = group(Path(tmp), mode, case, smoke, env, bucket)
        try:
            yield nodes
            first = int(case == "failover")
            live = nodes.children[first:] + nodes.apps[0 if mode == "restate-cluster" else first:]
            require(all(p.poll() is None for p in live), "server exited")
        finally:
            for child in nodes.apps + nodes.children:
                if child.poll() is None:
                    child.kill()
                child.wait()
