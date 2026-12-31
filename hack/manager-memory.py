"""Measure a published Linux manager against a synthetic loopback Kubernetes API.

Run from the repository root, once per binary (requires cgroup v2, user systemd,
Python 3.9+ and openssl). For example, before and after a change, use separate output
directories and run this script against both.

    dotnet publish ValkeyCube.csproj -c Release -r linux-x64 -o bin/before
    python3 hack/manager-memory.py bin/before/ValkeyCube

The cluster has pending Pods and no Valkey connections. Status writes are
acknowledged without persisting them. RSS includes file-backed pages. The
cgroup working set estimate subtracts inactive file pages from memory.current.
File-cache accounting can vary across kernels.
"""

import argparse
import json
import os
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

CR = "valkey.valkey-cube.io/v1alpha1"
KINDS = {
    k.lower() + "s": k
    for k in [
        "Pod",
        "Secret",
        "ConfigMap",
        "Service",
        "PersistentVolumeClaim",
        "Job",
        "PodDisruptionBudget",
        "ValkeyCluster",
        "ValkeyUser",
        "ValkeyRestore",
        "ValkeyBackup",
        "ValkeyScheduledBackup",
        "ValkeySentinel",
    ]
}
watches = {}
stopping = threading.Event()
done = threading.Event()
objects = {}
patches = []
reads = set()
FILES = {"configmaps/db-vkc-cfg", "secrets/db-vkc-acl"}


def add(kind, name, **body):
    meta = {
        "name": name,
        "namespace": "test",
        "uid": name,
        "resourceVersion": str(len(objects) + 2),
        "generation": 1,
    }
    version = CR if kind.startswith("Valkey") else "v1"
    objects[f"{kind.lower()}s/{name}"] = dict(kind=kind, apiVersion=version, metadata=meta, **body)
    return meta


cluster = add("ValkeyCluster", "db", spec={"shards": 3, "replicasPerShard": 1, "maintenance": {"paused": True}})
cluster["finalizers"] = ["valkey.valkey-cube.io/finalizer"]
for name in ("alice", "bob"):
    meta = add(
        "ValkeyUser",
        name,
        spec={
            "targetRef": {"kind": "ValkeyCluster", "name": "db"},
            "username": name,
            "passwordSecretRef": {"name": name, "key": "password"},
            "aclRules": ["+@read", "~app:*"],
        },
    )
    meta["finalizers"] = ["valkey.valkey-cube.io/user-finalizer"]
    add("Secret", name, data={"password": "bG9jYWw="})
for i in range(6):
    name = f"db-vkc-s{i // 2}-{i}"
    labels = {
        "valkey-cube.io/" + key: value
        for key, value in [
            ("kind", "ValkeyCluster"),
            ("target", "db"),
            ("target-uid", "db"),
            ("member-id", str(i)),
            ("shard-id", str(i // 2)),
            ("tier", "core"),
            ("incarnation", "0"),
        ]
    }
    claim = add("PersistentVolumeClaim", name + "-pvc-0", status={"phase": "Bound"})
    claim["labels"] = labels
    pod = add(
        "Pod",
        name,
        spec={"containers": [{"name": "data", "image": "valkey:9.2"}]},
        status={"phase": "Pending"},
    )
    pod["labels"] = labels
    pod["ownerReferences"] = [
        {"apiVersion": CR, "kind": "ValkeyCluster", "name": "db", "uid": "db", "controller": True}
    ]


class API(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def handle(self):
        try:
            super().handle()
        except ConnectionError:
            # Shutdown can close a keep-alive socket during the next TLS read.
            if not stopping.is_set():
                raise

    def log_message(self, *args):
        pass

    def do_PATCH(self):
        path = urlsplit(self.path).path
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        key = "/".join(path.removesuffix("/status").split("/")[-2:])
        if key in FILES and body.get("data"):
            body["metadata"].update(uid=body["metadata"]["name"], resourceVersion="400")
            objects[key] = body
        elif not path.endswith("/status") or not body.get("status"):
            self.send_error(400)
            return
        self.reply(objects[key])
        patches.append(key)

    def do_GET(self):
        url = urlsplit(self.path)
        resource = url.path.split("/")[-1]
        if resource not in KINDS:
            key = "/".join(url.path.split("/")[-2:])
            reads.add(key)
            if key in objects:
                self.reply(objects[key])
            else:
                error = {
                    "kind": "Status",
                    "apiVersion": "v1",
                    "reason": "NotFound",
                    "status": "Failure",
                    "code": 404,
                }
                self.reply(error, 404)
            return

        query = parse_qs(url.query)
        if query.get("watch") == ["true"]:
            if query.get("resourceVersion") != ["1"] or "labelSelector" in query or "fieldSelector" in query:
                self.send_error(400)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Connection", "close")
            self.end_headers()
            watches[resource] = self.wfile
            done.wait()
            return

        # Start empty, then serve namespaced inventory reads after watch delivery.
        items = []
        if "/namespaces/" in url.path:
            items = [v for k, v in list(objects.items()) if k.startswith(resource + "/")]
        version = (
            url.path.split("/namespaces/")[0] if "/namespaces/" in url.path else url.path.rsplit("/", 1)[0]
        )
        version = version.split("/", 2)[2]
        meta = {"resourceVersion": "1"}
        self.reply({"apiVersion": version, "kind": KINDS[resource] + "List", "metadata": meta, "items": items})

    def reply(self, obj, code=200):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def measure(process):
    proc = Path("/proc") / str(process.pid)

    def wait_for(condition, description):
        for _ in range(150):
            if process.poll() is not None:
                raise RuntimeError(f"manager exited with {process.returncode}")
            if condition():
                return
            time.sleep(0.1)
        raise TimeoutError(description)

    wait_for(lambda: watches.keys() == KINDS.keys(), "missing watches")
    cg = Path("/sys/fs/cgroup" + (proc / "cgroup").read_text().strip()[3:])
    if (cg / "memory.max").read_text().strip() != str(128 * 1024 * 1024):
        raise RuntimeError("128 MiB cgroup limit missing")

    def sample(stage):
        fields = dict(line.split(":", 1) for line in (proc / "status").read_text().splitlines())
        values = [
            f"{key}={int(fields[key].split()[0]) / 1024:.2f}"
            for key in ("VmRSS", "RssAnon", "RssFile", "VmHWM", "VmSwap")
        ]
        stats = dict(line.split() for line in (cg / "memory.stat").read_text().splitlines())
        current = int((cg / "memory.current").read_text())
        working = current - int(stats["inactive_file"])
        values.append(f"cgroup={current / 2**20:.2f}")
        values.append(f"workingSet={working / 2**20:.2f}")
        print(stage, "MiB", *values, flush=True)

    def send(key, obj, event="ADDED"):
        stream = watches[key.split("/")[0]]
        stream.write(json.dumps({"type": event, "object": obj}).encode() + b"\n")

    time.sleep(2)
    sample("idle")
    for key, obj in list(objects.items()):
        send(key, obj)
    wait_for(
        lambda: {"valkeyclusters/db", "valkeyusers/alice", "valkeyusers/bob"} <= set(patches),
        "missing status patches",
    )
    time.sleep(2)
    sample("paused")

    # Give each watch a distinct missing target to prove routing, independent
    # of scheduled requeues. Job ownership targets a backup, PVCs use labels.
    for kind in ("ConfigMap", "Service", "Secret", "Job", "PersistentVolumeClaim"):
        name = "owner-" + kind.lower()
        meta = {"name": name, "namespace": "test", "uid": name, "resourceVersion": "80"}
        owner = "ValkeyBackup" if kind == "Job" else "ValkeyCluster"
        if kind == "PersistentVolumeClaim":
            meta["labels"] = {"valkey-cube.io/kind": owner, "valkey-cube.io/target": name}
        else:
            meta["ownerReferences"] = [
                {"apiVersion": CR, "kind": owner, "name": name, "uid": name, "controller": True}
            ]
        version = "batch/v1" if kind == "Job" else "v1"
        send(kind.lower() + "s", {"kind": kind, "apiVersion": version, "metadata": meta})
        target = f"{owner.lower()}s/{name}"
        wait_for(lambda target=target: target in reads, f"{kind} watch did not enqueue {target}")

    # Exercise retention of unrelated payloads (4 MiB total) and use an unowned
    # Secret update on the same stream as a marker for event processing.
    for i in range(128):
        name = f"other-{i}"
        meta = {"name": name, "namespace": "other", "uid": name, "resourceVersion": str(100 + i)}
        payload = {"payload": "AAAA" * 10922}
        send("secrets", {"apiVersion": "v1", "kind": "Secret", "metadata": meta, "data": payload})
    start = len(patches)
    secret = objects["secrets/alice"]
    secret["metadata"]["resourceVersion"] = "300"
    secret["data"]["password"] = "bmV3"
    send("secrets", secret, "MODIFIED")
    wait_for(
        lambda: {"valkeyusers/alice", "valkeyclusters/db"} <= set(patches[start:]),
        "Secret update did not requeue user and cluster",
    )
    time.sleep(2)
    sample("secrets")

    # Unpause to exercise native apply serialization for a ConfigMap and Secret.
    db = objects["valkeyclusters/db"]
    db["metadata"].update(resourceVersion="350", generation=2)
    db["spec"].update(maintenance={"paused": False}, tls={"enabled": False})
    send("valkeyclusters", db, "MODIFIED")
    wait_for(
        lambda: FILES <= set(patches),
        "missing workload apply requests",
    )
    time.sleep(2)
    sample("projection")


def main(root, binary):
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-keyout",
            "tls.key",
            "-out",
            "tls.crt",
        ],
        cwd=root,
        check=True,
        stderr=subprocess.DEVNULL,
    )
    api = ThreadingHTTPServer(("127.0.0.1", 0), API)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(root / "tls.crt", root / "tls.key")
    api.socket = ctx.wrap_socket(api.socket, server_side=True)
    threading.Thread(target=api.serve_forever, daemon=True).start()
    (root / "config").write_text(f"""apiVersion: v1
kind: Config
clusters:
- name: local
  cluster:
    server: https://127.0.0.1:{api.server_port}
    insecure-skip-tls-verify: true
contexts:
- name: local
  context:
    cluster: local
    user: local
current-context: local
users:
- name: local
  user:
    token: local
""")
    # Use a private, cold copy so the manager cgroup is charged for loading
    # the executable. Never evict the source binary or drop global caches.
    copy = root / "manager"
    shutil.copy(binary, copy)
    with open(copy, "rb") as f:
        os.fsync(f.fileno())
        os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    cmd = [
        "systemd-run",
        "--user",
        "--scope",
        "-p",
        "MemoryMax=128M",
        "-p",
        "MemorySwapMax=0",
        "-p",
        "CPUQuota=50%",
        str(copy),
        "--webhook-cert-path",
        str(root),
        "--webhook-port",
        str(port()),
        "--health-probe-bind-address",
        "127.0.0.1:" + str(port()),
    ]
    env = dict(
        os.environ,
        HOME=str(root),
        KUBECONFIG=str(root / "config"),
        NO_PROXY="*",
        no_proxy="*",
    )
    with api, subprocess.Popen(cmd, env=env, cwd=root) as process:
        try:
            measure(process)
        finally:
            stopping.set()
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                raise
            finally:
                done.set()
                api.shutdown()
        if process.returncode:
            raise RuntimeError(f"manager shutdown exited with {process.returncode}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    Path("bin").mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir="bin") as tmp:
        main(Path(tmp).resolve(), args.binary)
