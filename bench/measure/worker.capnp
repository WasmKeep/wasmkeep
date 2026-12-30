using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "main", worker = .worker),
    (name = "do-storage", disk = (path = "do", writable = true)),
  ],
  sockets = [ (name = "http", address = "127.0.0.1:PORT", http = (), service = "main") ],
);

const worker :Workerd.Worker = (
  modules = [ (name = "objects.mjs", esModule = embed "objects.mjs") ],
  compatibilityDate = "2026-10-01",
  durableObjectNamespaces = [
    (className = "Ledger", uniqueKey = "bench-ledger", enableSql = true),
    (className = "Room", uniqueKey = "bench-room", enableSql = true)
  ],
  durableObjectStorage = (localDisk = "do-storage"),
  bindings = [
    (name = "LEDGER", durableObjectNamespace = "Ledger"),
    (name = "ROOM", durableObjectNamespace = "Room")
  ]
);
