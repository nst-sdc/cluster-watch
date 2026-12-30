#!/usr/bin/env python3
"""cluster-watch: live per-user compute view of a Kubernetes cluster.

Standard library only. Reads the Kubernetes API (read-only), groups namespaces
into one bucket per owner, and serves a public view (totals per bucket) and an
admin view (workloads, nodes, reclaim candidates) from the same page.
"""
import calendar
from email.message import EmailMessage
import base64
import collections
import gzip
import hashlib
import hmac
import html
import json
import os
import re
import secrets
import select
import smtplib
import socket
import sqlite3
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", "8080"))
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "10"))
HISTORY_POINTS = int(os.environ.get("HISTORY_POINTS", "360"))  # 1 h at 10 s
# Sign-in is by e-mailed one-time code, for addresses on these domains only.
ALLOWED_DOMAINS = {d.strip().lower().lstrip("@") for d in os.environ.get("ALLOWED_EMAIL_DOMAINS", "").split(",") if d.strip()}
ADMIN_EMAILS = {e.strip().lower() for e in os.environ.get("ADMIN_EMAILS", "").split(",") if e.strip()}
SMTP_HOST = os.environ.get("SMTP_HOST", "")
SMTP_PORT = int(os.environ.get("SMTP_PORT") or 587)
SMTP_USER = os.environ.get("SMTP_USER", "")
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "")
SMTP_FROM = os.environ.get("SMTP_FROM") or SMTP_USER
OTP_TO_LOG = os.environ.get("OTP_TO_LOG", "") == "1"  # local development only: print codes instead of mailing them
# Until a mail account exists: write codes to this file (on the data volume, so reading one needs
# shell access to the pod, not just its logs). Remove the setting once SMTP is configured.
OTP_FILE = os.environ.get("OTP_FILE", "")
OTP_MINUTES, OTP_ATTEMPTS, OTP_RESEND_SECONDS = 10, 5, 60
# Automatic compute: every verified address gets one namespace with the minimum quota.
#   off  = sign-in only          plan = record what would be created, change nothing
#   live = create it in the cluster
PROVISION = os.environ.get("PROVISION", "off")
# Same as the quota existing students were set up with by hand (student-quota), so every way in gives the same.
MIN_QUOTA = {"cpu": 2.0, "mem_gi": 4, "cpu_lim": 4.0, "mem_lim_gi": 8, "storage_gi": 10, "pods": 20, "gpu": 0}
CAPACITY_LIMIT = float(os.environ.get("CAPACITY_LIMIT", "0.8"))  # stop granting above this share of CPU reserved
IDLE_WARN_DAYS = int(os.environ.get("IDLE_WARN_DAYS", "7"))
IDLE_STOP_DAYS = int(os.environ.get("IDLE_STOP_DAYS", "14"))
# When the cluster is full and someone is waiting, unused work is reclaimed in hours, not days.
PRESSURE_IDLE_HOURS = float(os.environ.get("PRESSURE_IDLE_HOURS", "6"))    # unused this long -> warned
PRESSURE_GRACE_MINUTES = int(os.environ.get("PRESSURE_GRACE_MINUTES", "60"))  # then stopped this long after the warning
IDLE_CPU = 0.01  # cores; below this a namespace counts as not being used
MAX_BOOST = {"cpu": 16, "mem_gi": 64, "gpu": 2, "days": 30}
# With the app's secret and a return address, people are sent to GitHub and come straight back (no code to type).
# The return address must sit under the address registered on the GitHub app, so it can be on another site's
# hostname; whatever arrives there is only passed on to this dashboard, which checks who is signed in.
# Clusters that share each card between several pods (HAMi) advertise GPU_SHARES slots per card, and a pod must
# say how much of the card's memory it wants. There, one "GPU" from the dashboard is GPU_MEM_MIB of memory on a
# card of GPU_CARD_MIB, so a card serves GPU_CARD_MIB // GPU_MEM_MIB people at once. All unset = whole GPUs.
# Which institute an address belongs to, for the admin's who-is-who (JSON: {"domain": "name"}).
INSTITUTES = dict({"adypu.edu.in": "ADYPU", "nst.rishihood.edu.in": "Rishihood", "smru.in": "SMRU", "newtonschool.co": "Newton School (staff)"},
                  **json.loads(os.environ.get("INSTITUTES", "") or "{}"))
# The same rule on Rancher: a GitHub sign-in there that no institute e-mail stands behind is switched off until the
# person has signed in here once (GitHub + e-mail code). off = leave Rancher alone, preview = only show what would
# happen, enforce = do it. Running work is never touched; accounts are switched off, never deleted.
RANCHER_GATE = os.environ.get("RANCHER_GATE", "off")
SHELL_IMAGE = os.environ.get("SHELL_IMAGE", "alpine/k8s:1.31.2")   # kubectl, helm and a shell, for the kubectl shell
CRON_TZ = os.environ.get("CRON_TZ", "Asia/Kolkata")
GPU_SHARES = max(1, int(os.environ.get("GPU_SHARES", "1") or 1))
GPU_MEM_MIB = max(0, int(os.environ.get("GPU_MEM_MIB", "0") or 0))
GPU_CARD_MIB = max(0, int(os.environ.get("GPU_CARD_MIB", "0") or 0))
GPU_PER_CARD = max(1, GPU_CARD_MIB // GPU_MEM_MIB) if GPU_MEM_MIB and GPU_CARD_MIB else 1
if GPU_MEM_MIB:   # the most anyone can be given is one whole card: every machine here has exactly one
    MAX_BOOST["gpu"] = GPU_PER_CARD
GITHUB_CLIENT_SECRET = os.environ.get("GITHUB_CLIENT_SECRET", "")
GITHUB_CALLBACK = os.environ.get("GITHUB_CALLBACK", "")
GITHUB_CLIENT_ID = os.environ.get("GITHUB_CLIENT_ID", "")  # public id of a GitHub OAuth app with Device Flow enabled
PUBLIC_API = os.environ.get("PUBLIC_API", "")  # API address students' kubeconfigs should point at
MANAGED_LABEL = "app.kubernetes.io/managed-by"
# Web addresses for people's apps: name.<APP_DOMAIN>. Empty = switched off. Needs the ingress rules in deploy/provision-rbac.yaml.
APP_DOMAIN = os.environ.get("APP_DOMAIN", "").strip().lower().strip(".")
INGRESS_CLASS = os.environ.get("INGRESS_CLASS", "traefik")
# GPU machines are often kept for GPU work with a taint such as nvidia.com/gpu=reserved:NoSchedule (Adypu's nst-n6),
# so CPU-only containers stay off them. A container that asks for a GPU is exactly what they are for.
GPU_TOLERATIONS = [{"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"}]
RESERVED_HOSTS = set("www api app apps admin mail smtp ftp ns ns1 ns2 cluster cluster-ru rancher os oss oss-tracker docs status "
                     "grafana prometheus longhorn traefik argocd fleet registry git auth login sso id nst nstsdc".split())
STORAGE_CLASS = os.environ.get("STORAGE_CLASS", "")   # for saved folders; empty = the cluster's default
FOLDER_GI = int(os.environ.get("FOLDER_GI", "5"))
FOLDER_MAX_GI = int(os.environ.get("FOLDER_MAX_GI", "100"))  # the most an admin can give one person      # size of each person's saved folder
JOB_HOURS = (6, 72)                                     # run-once work: default and longest time limit
WORKSPACE_IMAGE = os.environ.get("WORKSPACE_IMAGE", "codercom/code-server:4.146.0")
OWNER_EMAIL_ANNOTATION = "nst.io/email"  # on a namespace: comma-separated addresses that own its bucket
CLUSTER_NAME = os.environ.get("CLUSTER_NAME", "Cluster")
CLUSTER_ID = os.environ.get("CLUSTER_ID", "") or re.sub(r"\W+", "-", CLUSTER_NAME.lower()).strip("-") or "cluster"
# Peer dashboards to federate with (each shows the others). JSON: [{"name":"Rishihood","url":"https://rishihood.nstsdc.org"}]
PEERS = json.loads(os.environ.get("PEERS", "[]"))
PEER_TOKEN = os.environ.get("PEER_TOKEN", "")  # shared secret; only dashboards holding it can read each other
PUSH_TO = json.loads(os.environ.get("PUSH_TO", "[]"))  # base URLs to push our snapshot to (for peers that cannot reach us)
# This dashboard's own public address. Peers show it so people know where to sign in for compute on this cluster.
PUBLIC_URL = os.environ.get("PUBLIC_URL", "").rstrip("/")
KUBE_API = os.environ.get("KUBE_API", "")  # set to a `kubectl proxy` URL for local runs
SESSION_HOURS = 24 * 30
# Signing in with a connected GitHub account is allowed while the e-mail address was confirmed (by code) this recently.
REVERIFY_DAYS = int(os.environ.get("REVERIFY_DAYS", "90") or 90)
SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"
HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR", os.path.join(HERE, "data"))
MINUTE_RETENTION_DAYS = 8  # minute detail; hourly rollups are kept for good

# Namespace -> owner overrides, JSON object, e.g. {"nft-big": "sai"}.
OWNER_MAP = {k: str(v).lower() for k, v in json.loads(os.environ.get("OWNER_MAP", "{}")).items()}
# Display names for nodes, real k8s name -> shown name (e.g. {"soul00-ms-7e82": "nst-rn2"}). Display only.
NODE_NAMES = json.loads(os.environ.get("NODE_NAMES", "{}"))
def node_disp(name): return NODE_NAMES.get(name, name)
# Shared namespaces whose workloads are named "<owner>-<app>"; split per owner.
SPLIT_NAMESPACES = set(filter(None, os.environ.get("SPLIT_NAMESPACES", "apps").split(",")))
OWNER_LABELS = ("nst.io/owner", "owner")
PLATFORM_EXACT = {
    "default", "local", "cert-manager", "istio-system", "keda", "hami-system",
    "gpu-operator-resources", "longhorn-system", "network-runtime", "nst-system",
    "fleet-default", "fleet-local", "camp-system", "cluster-watch",
}
PLATFORM_RE = re.compile(r"^(kube-|cattle-|cluster-fleet-|c-[a-z0-9]{5}($|-)|p-[a-z0-9]{5}$|local-p-|u-[a-z0-9]+$)")

# ---------------------------------------------------------------- kube access


def _in_cluster():
    return not KUBE_API


def kube_get(path, timeout=20, raw=False):
    if _in_cluster():
        url = "https://kubernetes.default.svc" + path
        with open(os.path.join(SA_DIR, "token")) as f:
            token = f.read().strip()
        ctx = ssl.create_default_context(cafile=os.path.join(SA_DIR, "ca.crt"))
        req = urllib.request.Request(url, headers={"Authorization": "Bearer " + token})
        resp = urllib.request.urlopen(req, timeout=timeout, context=ctx)
    else:
        resp = urllib.request.urlopen(KUBE_API.rstrip("/") + path, timeout=timeout)
    body = resp.read()
    return body.decode("utf-8", "replace") if raw else json.loads(body)


def kube_send(method, path, body=None, content_type="application/json"):
    """A write to the cluster. Only ever called when PROVISION is live."""
    assert PROVISION == "live"
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": content_type}
    if _in_cluster():
        with open(os.path.join(SA_DIR, "token")) as f:
            headers["Authorization"] = "Bearer " + f.read().strip()
        ctx = ssl.create_default_context(cafile=os.path.join(SA_DIR, "ca.crt"))
        req = urllib.request.Request("https://kubernetes.default.svc" + path, data=data, headers=headers, method=method)
        return json.loads(urllib.request.urlopen(req, timeout=20, context=ctx).read())
    req = urllib.request.Request(KUBE_API.rstrip("/") + path, data=data, headers=headers, method=method)
    return json.loads(urllib.request.urlopen(req, timeout=20).read())


def kube_as(token, method, path, body=None, content_type="application/json", raw=False):
    """A call made with a student's own service-account token, so the cluster's permissions,
    quota and policies decide what is allowed - not this program."""
    assert PROVISION == "live" and _in_cluster()
    data = json.dumps(body).encode() if body is not None else None
    ctx = ssl.create_default_context(cafile=os.path.join(SA_DIR, "ca.crt"))
    req = urllib.request.Request("https://kubernetes.default.svc" + path, data=data, method=method,
                                 headers={"Content-Type": content_type, "Authorization": "Bearer " + token})
    out = urllib.request.urlopen(req, timeout=20, context=ctx).read()
    return out.decode("utf-8", "replace") if raw else json.loads(out)


def kube_stream(token, path, upgrade=False):
    """A long-lived connection to the cluster API made with a student's own token: a WebSocket
    (exec) when upgrade is set, otherwise a plain close-delimited stream (following logs).
    Returns (socket, status, bytes already read past the headers)."""
    assert PROVISION == "live" and _in_cluster()
    host = "kubernetes.default.svc"
    ctx = ssl.create_default_context(cafile=os.path.join(SA_DIR, "ca.crt"))
    s = ctx.wrap_socket(socket.create_connection((host, 443), timeout=20), server_hostname=host)
    if upgrade:
        req = ("GET %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
               "Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: v4.channel.k8s.io\r\n\r\n"
               % (path, host, token, base64.b64encode(os.urandom(16)).decode()))
    else:  # HTTP/1.0, so the reply is not chunked: everything after the headers is the stream itself
        req = "GET %s HTTP/1.0\r\nHost: %s\r\nAuthorization: Bearer %s\r\n\r\n" % (path, host, token)
    s.sendall(req.encode())
    buf = b""
    while b"\r\n\r\n" not in buf and len(buf) < 65536:
        chunk = s.recv(4096)
        if not chunk:
            break
        buf += chunk
    head, _, rest = buf.partition(b"\r\n\r\n")
    try:
        status = int(head.split(None, 2)[1])
    except (IndexError, ValueError):
        status = 502
    return s, status, rest


def ws_frame(op, data=b"", mask=False):
    """One complete WebSocket frame. Frames we send to the cluster API must be masked."""
    n = len(data)
    head = bytes([0x80 | op]) + (bytes([(0x80 if mask else 0) | n]) if n < 126 else
                                 bytes([(0x80 if mask else 0) | 126]) + n.to_bytes(2, "big") if n < 65536 else
                                 bytes([(0x80 if mask else 0) | 127]) + n.to_bytes(8, "big"))
    if not mask:
        return head + data
    key = os.urandom(4)
    return head + key + _ws_xor(data, key)


def _ws_xor(data, key):
    n = len(data)
    if not n:
        return b""
    return (int.from_bytes(data, "big") ^ int.from_bytes((key * (n // 4 + 1))[:n], "big")).to_bytes(n, "big")


class WSBuf:
    """Turns the bytes arriving on a WebSocket into whole messages: feed() returns [(opcode, payload)]."""
    LIMIT = 1 << 20

    def __init__(self, initial=b""):
        self.buf, self.parts, self.op = bytearray(initial), [], 2

    def feed(self, data=b""):
        self.buf += data
        out = []
        while True:
            b = self.buf
            if len(b) < 2:
                break
            n, pos = b[1] & 0x7F, 2
            if n == 126:
                if len(b) < 4:
                    break
                n, pos = int.from_bytes(b[2:4], "big"), 4
            elif n == 127:
                if len(b) < 10:
                    break
                n, pos = int.from_bytes(b[2:10], "big"), 10
            if n > self.LIMIT:
                raise ValueError("frame too large")
            masked = b[1] & 0x80
            start = pos + (4 if masked else 0)
            if len(b) < start + n:
                break
            payload = bytes(b[start:start + n])
            if masked:
                payload = _ws_xor(payload, bytes(b[pos:pos + 4]))
            fin, op = b[0] & 0x80, b[0] & 0x0F
            del self.buf[:start + n]
            if op >= 8:  # close, ping, pong: never fragmented
                out.append((op, payload))
                continue
            if op:
                self.op, self.parts = op, [payload]
            else:
                self.parts.append(payload)
            if sum(map(len, self.parts)) > self.LIMIT:
                raise ValueError("message too large")
            if fin:
                out.append((self.op, b"".join(self.parts)))
                self.parts = []
        return out


def scrape_pod(pod, port):
    """Prometheus text from a pod: directly in-cluster, through the API proxy locally."""
    if _in_cluster():
        url = "http://%s:%d/metrics" % (pod["status"]["podIP"], port)
        return urllib.request.urlopen(url, timeout=4).read().decode("utf-8", "replace")
    m = pod["metadata"]
    return kube_get("/api/v1/namespaces/%s/pods/%s:%d/proxy/metrics" % (m["namespace"], m["name"], port),
                    timeout=6, raw=True)


_PROM_LINE = re.compile(r"^([a-zA-Z_:][\w:]*)(?:\{(.*)\})?\s+(\S+)")
_PROM_LABEL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')


def parse_prom(text):
    for line in text.splitlines():
        if not line or line[0] == "#":
            continue
        m = _PROM_LINE.match(line)
        if not m:
            continue
        try:
            val = float(m.group(3))
        except ValueError:
            continue
        yield m.group(1), dict(_PROM_LABEL.findall(m.group(2) or "")), val


# ---------------------------------------------------------------- quantities

_CPU_SUFFIX = {"n": 1e-9, "u": 1e-6, "m": 1e-3}
_MEM_SUFFIX = {"Ki": 2**10, "Mi": 2**20, "Gi": 2**30, "Ti": 2**40,
               "k": 1e3, "K": 1e3, "M": 1e6, "G": 1e9, "T": 1e12, "m": 1e-3}


def cpu_q(q):
    if not q:
        return 0.0
    q = str(q)
    if q[-1] in _CPU_SUFFIX:
        return float(q[:-1]) * _CPU_SUFFIX[q[-1]]
    return float(q)


def mem_q(q):
    if not q:
        return 0.0
    q = str(q)
    for suf in ("Ki", "Mi", "Gi", "Ti"):
        if q.endswith(suf):
            return float(q[:-2]) * _MEM_SUFFIX[suf]
    if q[-1] in _MEM_SUFFIX:
        return float(q[:-1]) * _MEM_SUFFIX[q[-1]]
    return float(q)


def age_seconds(ts, now):
    try:
        return max(0, int(now - calendar.timegm(time.strptime(ts, "%Y-%m-%dT%H:%M:%SZ"))))
    except Exception:
        return 0


# ---------------------------------------------------------------- collection


def pod_gpus(spec):
    """How much GPU a pod (or pod template) asks for, in the units the dashboard hands out: whole GPUs, or on a
    cluster that shares its cards, shares of GPU_MEM_MIB of one card's memory."""
    total = 0
    for c in spec.get("containers", []):
        lim = c.get("resources", {}).get("limits") or {}
        n = int(float(lim.get("nvidia.com/gpu", 0) or 0))
        if n and GPU_MEM_MIB and lim.get("nvidia.com/gpumem"):
            try:
                n *= max(1, -(-int(float(mem_q(lim["nvidia.com/gpumem"]) if not str(lim["nvidia.com/gpumem"]).isdigit() else lim["nvidia.com/gpumem"])) // GPU_MEM_MIB))
            except (TypeError, ValueError):
                pass
        total += n
    return total


class Collector:
    gpu_free, gpu_holders, gpu_seen = 0, {}, 0

    def __init__(self):
        self.lock = threading.Lock()
        self.history = {}  # bucket id -> deque of (cpu, mem)
        self.pub_obj = self.adm_obj = {"ready": False, "cluster_name": CLUSTER_NAME}
        self.admin = self._pack(self.adm_obj)
        self.annotated = {}  # email -> bucket ids, from namespace annotations
        self.rancher_owned = {}  # Rancher user id -> bucket ids, from namespace annotations
        self.split_buckets = set()  # buckets named after a GitHub login (workloads in the shared apps namespace)
        self.last_ok = 0
        self.error = None

    @staticmethod
    def _pack(obj):
        raw = json.dumps(obj, separators=(",", ":")).encode()
        return raw, gzip.compress(raw, 5)

    def run_forever(self):
        while True:
            t0 = time.time()
            try:
                pub, adm = self.collect()
                with self.lock:
                    self.pub_obj, self.adm_obj, self.admin = pub, adm, self._pack(adm)
                    self.last_ok, self.error = time.time(), None
            except Exception as e:  # keep serving the last good snapshot
                self.error = "%s: %s" % (type(e).__name__, e)
                print("collect failed:", self.error, flush=True)
            time.sleep(max(1.0, POLL_SECONDS - (time.time() - t0)))

    # -- ownership

    @staticmethod
    def _ns_owner(ns_items):
        """namespace -> (bucket id, kind)."""
        owners, out = set(), {}
        for ns in ns_items:
            labels = ns["metadata"].get("labels") or {}
            for key in OWNER_LABELS:
                if labels.get(key):
                    owners.add(labels[key].lower())
        owners.update(OWNER_MAP.values())
        for ns in ns_items:
            name = ns["metadata"]["name"]
            labels = ns["metadata"].get("labels") or {}
            owner = OWNER_MAP.get(name) or next((labels[k].lower() for k in OWNER_LABELS if labels.get(k)), None)
            if owner:
                out[name] = (owner, "user")
            elif name in owners:  # a namespace named exactly like a known user
                out[name] = (name, "user")
            elif name in PLATFORM_EXACT or PLATFORM_RE.match(name):
                out[name] = ("platform", "platform")
            else:
                out[name] = (name, "project")
        return out

    def _gpu(self, pods):
        """Per-node GPU readings (DCGM) and per-pod vGPU usage (HAMi monitor)."""
        nodes, per_pod = {}, {}
        for p in pods:
            if p["status"].get("phase") != "Running" or not p["status"].get("podIP"):
                continue
            labels = p["metadata"].get("labels") or {}
            node = p["spec"].get("nodeName")
            try:
                if labels.get("app") == "nvidia-dcgm-exporter":
                    g = nodes.setdefault(node, {"node": node})
                    for name, lb, val in parse_prom(scrape_pod(p, 9400)):
                        field = {"DCGM_FI_DEV_GPU_UTIL": "util", "DCGM_FI_DEV_FB_USED": "mem_used_mib",
                                 "DCGM_FI_DEV_FB_FREE": "mem_free_mib", "DCGM_FI_DEV_GPU_TEMP": "temp",
                                 "DCGM_FI_DEV_POWER_USAGE": "power"}.get(name)
                        if field:
                            g[field] = g.get(field, 0) + val if field.startswith("mem") else max(g.get(field, 0), val)
                            g["model"] = lb.get("modelName", g.get("model", ""))
                elif labels.get("app.kubernetes.io/component") == "hami-device-plugin":
                    for name, lb, val in parse_prom(scrape_pod(p, 9394)):
                        ns, pod = lb.get("podnamespace") or lb.get("namespace"), lb.get("podname") or lb.get("pod")
                        if not ns or not pod:
                            continue
                        low = name.lower()
                        d = per_pod.setdefault((ns, pod), {"mem": 0.0, "util": 0.0})
                        if "memory" in low and ("usage" in low or "used" in low) and "limit" not in low:
                            d["mem"] += val
                        elif "util" in low:
                            d["util"] = max(d["util"], val)
            except Exception:
                continue
        return list(nodes.values()), per_pod

    # -- one snapshot

    def collect(self):
        self._work_rec, self._work_seen = {}, {}
        now = time.time()
        ns_items = kube_get("/api/v1/namespaces")["items"]
        # Ended-with-an-error pods are read separately and capped: a machine in trouble can leave thousands of evicted
        # copies of one pod behind, and reading them all at once is what took this dashboard down on 1 Dec 2026.
        pods = kube_get("/api/v1/pods?fieldSelector=status.phase%21%3DFailed")["items"]
        pods += kube_get("/api/v1/pods?fieldSelector=status.phase%3DFailed&limit=300")["items"]
        nodes = kube_get("/api/v1/nodes")["items"]
        quotas = kube_get("/api/v1/resourcequotas")["items"]
        pod_metrics = kube_get("/apis/metrics.k8s.io/v1beta1/pods")["items"]
        node_metrics = kube_get("/apis/metrics.k8s.io/v1beta1/nodes")["items"]
        gpu_nodes, gpu_pods = self._gpu(pods)
        # GPU shares nobody has been given yet, and since when each namespace has held one. Counted per machine, and
        # never more than the card really has left: memory taken by programs run directly on the machine, outside
        # Kubernetes, is not offered to anyone.
        room, booked, holders = {}, collections.Counter(), {}
        for n in nodes:
            if not n["spec"].get("unschedulable") and any(c["type"] == "Ready" and c["status"] == "True" for c in n["status"].get("conditions", [])):
                cards = int(float((n["status"].get("allocatable") or {}).get("nvidia.com/gpu", 0) or 0)) // GPU_SHARES
                if cards:
                    room[n["metadata"]["name"]] = cards * GPU_PER_CARD  # places for one more person, not raw slots
        for p in pods:
            want = pod_gpus(p["spec"])
            if p["spec"].get("nodeName") and p["status"].get("phase") in ("Pending", "Running"):
                booked[p["spec"]["nodeName"]] += want
                t = calendar.timegm(time.strptime(p["metadata"]["creationTimestamp"], "%Y-%m-%dT%H:%M:%SZ"))
                key = (p["metadata"]["namespace"], "gpu" if want else "cpu")
                holders[key] = min(holders.get(key, t), t)
        real = {g["node"]: g for g in gpu_nodes}
        free = 0
        for node, places in room.items():
            left = places - booked[node]
            g = real.get(node)
            if g and GPU_MEM_MIB and "mem_free_mib" in g:
                if not booked[node] and g.get("mem_used_mib", 0) > 500:   # nobody here was given this card, yet it is in use
                    g["outside_mib"] = g["mem_used_mib"]
                    left = min(left, int(g["mem_free_mib"] // GPU_MEM_MIB))
            free += max(0, left)
        self.gpu_free, self.gpu_holders, self.gpu_seen = max(0, free), holders, now

        ns_owner = self._ns_owner(ns_items)
        usage = {}
        for pm in pod_metrics:
            c = sum(cpu_q(x["usage"].get("cpu")) for x in pm["containers"])
            m = sum(mem_q(x["usage"].get("memory")) for x in pm["containers"])
            usage[(pm["metadata"]["namespace"], pm["metadata"]["name"])] = (c, m)

        buckets = {}

        def bucket(bid, kind):
            if bid not in buckets:
                buckets[bid] = {
                    "id": bid, "name": bid, "kind": kind, "cpu": 0.0, "mem": 0.0,
                    "cpu_req": 0.0, "mem_req": 0.0, "cpu_lim": 0.0, "mem_lim": 0.0,
                    "quota_cpu": 0.0, "quota_mem": 0.0, "gpu": 0, "gpu_mem_used": 0.0, "gpu_util": 0.0,
                    "running": 0, "pending": 0, "failed": 0, "done": 0, "since": 0, "blocked": 0, "unbounded": 0,
                    "_ns": set(), "_pods": [], "_caps": {}, "_quota": {},
                }
            return buckets[bid]

        created = {ns["metadata"]["name"]: calendar.timegm(time.strptime(ns["metadata"]["creationTimestamp"],
                                                                         "%Y-%m-%dT%H:%M:%SZ")) for ns in ns_items}
        for name, (bid, kind) in ns_owner.items():
            if name not in SPLIT_NAMESPACES:
                b = bucket(bid, kind)
                b["_ns"].add(name)
                b["since"] = min(b["since"] or created[name], created[name])

        node_load = collections.defaultdict(lambda: {"pods": 0, "cpu_req": 0.0, "mem_req": 0.0})
        for p in pods:
            meta, spec, status = p["metadata"], p["spec"], p["status"]
            ns, phase = meta["namespace"], status.get("phase", "Unknown")
            bid, kind = ns_owner.get(ns, (ns, "project"))
            if ns in SPLIT_NAMESPACES and "-" in meta["name"]:
                bid, kind = meta["name"].split("-", 1)[0].lower(), "user"
            hub_user = (meta.get("labels") or {}).get("hub.jupyter.org/username")
            if hub_user:   # a JupyterHub notebook: it is that person's work, though it lives in the hub's shared namespace
                bid, kind = hub_user.lower(), "user"
            b = bucket(bid, kind)
            if not hub_user:   # the hub's namespace is never counted as theirs (nothing there is handed over to them)
                b["_ns"].add(ns)
            if phase == "Succeeded":  # finished job pods: counted, not listed
                b["done"] += 1
                continue
            creq = mreq = clim = mlim = 0.0
            gpu, capped = 0, True
            for c in spec.get("containers", []):
                res = c.get("resources") or {}
                rq, lm = res.get("requests") or {}, res.get("limits") or {}
                creq += cpu_q(rq.get("cpu"))
                mreq += mem_q(rq.get("memory"))
                clim += cpu_q(lm.get("cpu"))
                mlim += mem_q(lm.get("memory"))
                capped = capped and bool(lm.get("cpu"))
                gpu += int(float(lm.get("nvidia.com/gpu", 0) or 0))
            cpu, mem = usage.get((ns, meta["name"]), (0.0, 0.0))
            waiting = next((cs["state"]["waiting"].get("reason") for cs in status.get("containerStatuses", [])
                            if cs.get("state", {}).get("waiting")), None)
            if phase == "Pending" and any(c.get("type") == "PodScheduled" and c.get("status") == "False"
                                          and c.get("reason") == "Unschedulable" and "Insufficient" in (c.get("message") or "")
                                          for c in status.get("conditions", [])):
                waiting = "No room on the cluster"
                # It counts as someone waiting for space (which shortens idle times and halves unused grants) only when
                # it could run on any machine and none has room. One pinned to particular machines, by a node selector
                # or a volume that lives on one machine, is waiting for those machines, not for space on the cluster.
                msg = " ".join(c.get("message") or "" for c in status.get("conditions", []) if c.get("type") == "PodScheduled")
                if "node affinity" not in msg and "node selector" not in msg.lower():
                    b["blocked"] += 1
            if phase == "Running":
                b["running"] += 1
            elif phase == "Pending":
                b["pending"] += 1
            else:
                b["failed"] += 1
            if phase in ("Running", "Pending"):
                b["cpu_req"] += creq
                b["mem_req"] += mreq
                b["cpu_lim"] += clim
                b["mem_lim"] += mlim
                b["gpu"] += gpu
                per_ns = b["_caps"].setdefault(ns, [0.0, False])
                per_ns[0] += clim
                if not capped:
                    b["unbounded"] += 1
                    per_ns[1] = True
                if spec.get("nodeName"):
                    nl = node_load[spec["nodeName"]]
                    nl["pods"] += 1
                    nl["cpu_req"] += creq
                    nl["mem_req"] += mreq
            g = gpu_pods.get((ns, meta["name"]), {})
            # One history line per piece of work (an app, a job, a schedule), so its own graph can be drawn. Pods come and
            # go under new names; the work's name stays. Cluster services are left out.
            owner0 = (meta.get("ownerReferences") or [{}])[0]
            work = (meta.get("labels") or {}).get("app") or re.sub(r"-[a-z0-9]{8,10}$", "", owner0.get("name") or "") or meta["name"]
            lab = meta.get("labels") or {}
            wtype = ("Home base (SSH)" if work == "home-base" else "GPU container (SSH)" if work == "gpu" and gpu
                     else "Browser workspace" if lab.get("cluster-watch/kind") == "workspace" and not lab.get("cluster-watch/plugin")
                     else "Plugin: " + lab["cluster-watch/plugin"] if lab.get("cluster-watch/plugin")
                     else "kubectl shell" if lab.get("cluster-watch/kind") == "shell"
                     else {"ReplicaSet": "App", "Job": "Job", "StatefulSet": "Stateful app", "DaemonSet": "Daemon"}.get(owner0.get("kind"), "Single pod"))
            if kind != "platform" and phase in ("Running", "Pending"):
                self._work_seen["work:%s/%s" % (ns, work)] = (ns, work, bid, kind, wtype, ", ".join(sorted({c["image"] for c in spec.get("containers", [])}))[:300], gpu)
            if kind != "platform" and phase == "Running":
                w = self._work_rec.setdefault("work:%s/%s" % (ns, work), [0.0, 0.0, 0.0, 0.0, 0])
                w[0] += cpu; w[1] += mem; w[2] += creq; w[3] += mreq; w[4] += 1
            b["cpu"] += cpu
            b["mem"] += mem
            b["gpu_mem_used"] += g.get("mem", 0.0)
            b["gpu_util"] = max(b["gpu_util"], g.get("util", 0.0))
            owner_ref = (meta.get("ownerReferences") or [{}])[0]
            b["_pods"].append({
                "ns": ns, "name": meta["name"], "node": node_disp(spec.get("nodeName") or ""),
                "bucket": bid, "bucket_kind": kind,
                "phase": waiting or phase, "cpu": round(cpu, 3), "mem": int(mem),
                "cpu_req": round(creq, 3), "cpu_lim": round(clim, 3), "mem_req": int(mreq), "mem_lim": int(mlim),
                "gpu": gpu, "gpu_mem": int(g.get("mem", 0)),
                "restarts": sum(cs.get("restartCount", 0) for cs in status.get("containerStatuses", [])),
                "age": age_seconds(status.get("startTime") or meta.get("creationTimestamp", ""), now),
                "image": ", ".join(sorted({c["image"] for c in spec.get("containers", [])})),
                "owner": ("%s/%s" % (owner_ref.get("kind"), owner_ref.get("name"))) if owner_ref else "",
                "work": work, "wtype": wtype,
            })

        for q in quotas:
            b = buckets.get(ns_owner.get(q["metadata"]["namespace"], ("", ""))[0])
            hard = (q.get("status") or {}).get("hard") or {}
            if b and q["metadata"]["namespace"] not in SPLIT_NAMESPACES:
                qc = cpu_q(hard.get("limits.cpu") or hard.get("requests.cpu"))
                if qc:
                    b["_quota"][q["metadata"]["namespace"]] = b["_quota"].get(q["metadata"]["namespace"], 0.0) + qc
                b["quota_cpu"] += qc
                b["quota_mem"] += mem_q(hard.get("limits.memory") or hard.get("requests.memory"))

        # nodes
        nm = {m["metadata"]["name"]: m["usage"] for m in node_metrics}
        node_rows = []
        tot = collections.Counter()
        for n in nodes:
            name = n["metadata"]["name"]
            ready = any(c["type"] == "Ready" and c["status"] == "True" for c in n["status"].get("conditions", []))
            alloc = n["status"].get("allocatable") or {}
            cap_c, cap_m = cpu_q(alloc.get("cpu")), mem_q(alloc.get("memory"))
            use = nm.get(name) or {}
            uc, um = cpu_q(use.get("cpu")), mem_q(use.get("memory"))
            tot["nodes"] += 1
            if ready:
                tot["ready"] += 1
                tot["cpu_cap"] += cap_c
                tot["mem_cap"] += cap_m
                tot["cpu"] += uc
                tot["mem"] += um
            roles = [k.split("/", 1)[1] for k in n["metadata"].get("labels", {}) if k.startswith("node-role.kubernetes.io/")]
            info = n["status"].get("nodeInfo") or {}
            capacity = n["status"].get("capacity") or {}
            node_rows.append(dict(node_load[name], name=node_disp(name), ready=ready, cpu=round(uc, 2), mem=int(um),
                                  cpu_cap=cap_c, mem_cap=int(cap_m), roles=roles,
                                  disk=int(mem_q(capacity.get("ephemeral-storage"))), os=info.get("osImage", ""),
                                  kernel=info.get("kernelVersion", ""), kubelet=info.get("kubeletVersion", ""),
                                  arch=info.get("architecture", ""), pod_cap=int(float(capacity.get("pods", 0) or 0)),
                                  gpu_mem=int(float((n["metadata"].get("labels") or {}).get("nvidia.com/gpu.memory", 0) or 0)) * 2**20,
                                  since=calendar.timegm(time.strptime(n["metadata"]["creationTimestamp"], "%Y-%m-%dT%H:%M:%SZ")),
                                  gpu=(n["metadata"].get("labels") or {}).get("nvidia.com/gpu.product", "")))

        # history + shaping
        out_pub, out_adm, reclaim = [], [], []
        pods_cpu = pods_mem = cpu_req = mem_req = 0.0
        for bid, b in buckets.items():
            hist = self.history.setdefault(bid, collections.deque(maxlen=HISTORY_POINTS))
            hist.append((b["cpu"], b["mem"]))
            pods_cpu += b["cpu"]
            pods_mem += b["mem"]
            cpu_req += b["cpu_req"]
            mem_req += b["mem_req"]
            step = max(1, len(hist) // 60)
            pts = list(hist)[::-1][::step][::-1]
            peak_cpu, peak_mem = max(h[0] for h in hist), max(h[1] for h in hist)
            pub = {k: (round(v, 3) if isinstance(v, float) else v) for k, v in b.items() if k[0] != "_"}
            # What the bucket may use: each namespace's quota, or its pods' limits where there is no quota.
            # One uncapped pod in a quota-less namespace means the bucket as a whole has no ceiling.
            cap, kinds = 0.0, set()
            for ns in set(b["_quota"]) | set(b["_caps"]):
                if ns in b["_quota"]:
                    cap += b["_quota"][ns]
                    kinds.add("quota")
                elif b["_caps"][ns][1]:
                    cap, kinds = 0.0, set()
                    break
                else:
                    cap += b["_caps"][ns][0]
                    kinds.add("limit")
            pub["cap_cpu"] = round(cap, 2)
            pub["cap_label"] = (kinds.pop() if len(kinds) == 1 else "allowed") if cap else ""
            pub["hist"] = [round(h[0], 2) for h in pts]
            pub["peak_cpu"] = round(peak_cpu, 3)
            out_pub.append(pub)
            adm = dict(pub, namespaces=sorted(b["_ns"]), peak_mem=int(peak_mem),
                       pods=sorted(b["_pods"], key=lambda x: -x["cpu"]))
            out_adm.append(adm)
            if bid != "platform":
                idle_cpu, idle_mem = b["cpu_req"] - peak_cpu, b["mem_req"] - peak_mem
                if idle_cpu >= 0.5 or idle_mem >= 1 * 2**30:
                    reclaim.append({"id": bid, "cpu_req": round(b["cpu_req"], 2), "peak_cpu": round(peak_cpu, 2),
                                    "idle_cpu": round(max(0, idle_cpu), 2), "mem_req": int(b["mem_req"]),
                                    "peak_mem": int(peak_mem), "idle_mem": int(max(0, idle_mem)),
                                    "running": b["running"]})
        for lst in (out_pub, out_adm):
            lst.sort(key=lambda x: (-x["cpu"], -x["running"], x["name"]))
        reclaim.sort(key=lambda r: -(r["idle_cpu"] + r["idle_mem"] / 2**32))
        for n in node_rows:  # nodes get the same live trace and long-term record as buckets
            key = "node:" + n["name"]
            hist = self.history.setdefault(key, collections.deque(maxlen=HISTORY_POINTS))
            hist.append((n["cpu"], n["mem"]))
            step = max(1, len(hist) // 60)
            n["hist"] = [round(h[0], 2) for h in list(hist)[::-1][::step][::-1]]
            n["cpu_req"], n["mem_req"] = round(n["cpu_req"], 2), int(n["mem_req"])
        for gone in set(self.history) - set(buckets) - {"node:" + n["name"] for n in node_rows}:
            del self.history[gone]

        gpus = []
        for g in gpu_nodes:
            total = g.get("mem_used_mib", 0) + g.get("mem_free_mib", 0)
            gpus.append({"node": node_disp(g["node"]), "model": g.get("model", ""), "util": g.get("util", 0),
                         "mem_used": int(g.get("mem_used_mib", 0) * 2**20), "mem_total": int(total * 2**20), "outside": int(g.get("outside_mib", 0) * 2**20),
                         "temp": g.get("temp", 0), "power": round(g.get("power", 0), 1)})
        gpus.sort(key=lambda g: g["node"])

        rec = {bid: (b["cpu"], b["mem"], b["cpu_req"], b["mem_req"], b["running"]) for bid, b in buckets.items()
               if b["running"] or b["pending"] or b["cpu"] > 0.001}
        for n in node_rows:
            if n["ready"]:
                rec["node:" + n["name"]] = (n["cpu"], n["mem"], n["cpu_req"], n["mem_req"], n["pods"])
        rec[CLUSTER_KEY] = (tot["cpu"], tot["mem"], cpu_req, mem_req, sum(b["running"] for b in buckets.values()))
        rec.update({k: tuple(v) for k, v in self._work_rec.items()})
        try:
            STORE.seen(now, self._work_seen)
            STORE.add(now, rec)
        except sqlite3.Error as e:
            print("history write failed:", e, flush=True)

        annotated = {}
        for ns in ns_items:
            mails = (ns["metadata"].get("annotations") or {}).get(OWNER_EMAIL_ANNOTATION, "")
            bid = ns_owner.get(ns["metadata"]["name"], ("", ""))[0]
            for mail in filter(None, (m.strip().lower() for m in mails.split(","))):
                annotated.setdefault(mail, set()).add(bid)
        self.annotated = annotated
        rancher_owned = {}
        for ns in ns_items:
            uid = (ns["metadata"].get("annotations") or {}).get("nst.io/rancher-user-id")
            if uid:
                rancher_owned.setdefault(uid, set()).add(ns_owner.get(ns["metadata"]["name"], ("", ""))[0])
        self.rancher_owned = rancher_owned
        self.split_buckets = {b["id"] for b in buckets.values() if b["_ns"] and b["_ns"] <= SPLIT_NAMESPACES}

        hist_len = max((len(h) for h in self.history.values()), default=0)
        cluster = {
            "nodes": tot["nodes"], "nodes_ready": tot["ready"],
            "cpu_cap": round(tot["cpu_cap"], 2), "mem_cap": int(tot["mem_cap"]),
            "cpu": round(tot["cpu"], 2), "mem": int(tot["mem"]),
            "pods_cpu": round(pods_cpu, 2), "pods_mem": int(pods_mem),
            "cpu_req": round(cpu_req, 2), "mem_req": int(mem_req), "gpus": gpus,
            "blocked": sum(b["blocked"] for bid, b in buckets.items() if bid != "platform"),
        }
        try:
            cluster["queued"] = PROV.queued()
        except Exception:
            cluster["queued"] = 0
        full = tot["cpu_cap"] > 0 and cpu_req + MIN_QUOTA["cpu"] > tot["cpu_cap"] * CAPACITY_LIMIT
        # "pressure": somebody is actually waiting for space right now
        cluster["full"] = bool(full)
        cluster["pressure"] = bool(cluster["blocked"] or cluster["queued"])
        base = {"ready": True, "ts": int(now), "cluster_name": CLUSTER_NAME, "cluster_id": CLUSTER_ID, "public_url": PUBLIC_URL, "poll": POLL_SECONDS, "busy_hours": PRESSURE_IDLE_HOURS,
                "window": hist_len * POLL_SECONDS, "cluster": cluster,
                "nodes": sorted(node_rows, key=lambda n: n["name"])}
        return (dict(base, admin=False, buckets=out_pub),
                dict(base, admin=True, buckets=out_adm, reclaim=reclaim))


# ---------------------------------------------------------------- history store

RANGES = {"1h": 3600, "6h": 6 * 3600, "24h": 86400, "7d": 7 * 86400, "30d": 30 * 86400, "all": 0}
CLUSTER_KEY = "_cluster"


class Store:
    """Usage history in SQLite: one row per bucket per minute, rolled up per hour for the long term.

    A bucket only gets a row for minutes in which it had something running; the "_cluster" row is
    written every minute, so a minute with a cluster row and no bucket row means the bucket was idle,
    and a minute without a cluster row means the dashboard was not recording.
    """

    def __init__(self, directory):
        os.makedirs(directory, exist_ok=True)
        self.path = os.path.join(directory, "history.db")
        self.acc, self.minute, self.last_prune = {}, None, 0
        db = self._open()
        db.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS minute(bucket TEXT, ts INTEGER, cpu REAL, cpu_max REAL, mem REAL, mem_max REAL,
                cpu_req REAL, mem_req REAL, pods INTEGER, PRIMARY KEY(bucket, ts)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS works(key TEXT PRIMARY KEY, ns TEXT, name TEXT, bucket TEXT, bkind TEXT, type TEXT, image TEXT,
                gpu INTEGER DEFAULT 0, first INTEGER, last INTEGER, purpose TEXT DEFAULT '');
            CREATE TABLE IF NOT EXISTS hour(bucket TEXT, ts INTEGER, n INTEGER, cpu REAL, cpu_max REAL, mem REAL, mem_max REAL,
                cpu_req REAL, mem_req REAL, pods INTEGER, PRIMARY KEY(bucket, ts)) WITHOUT ROWID;
        """)
        db.close()

    def _open(self):
        return sqlite3.connect(self.path, timeout=10)

    def add(self, now, rows):
        """rows: bucket -> (cpu, mem, cpu_req, mem_req, pods). Averages the polls inside each minute."""
        minute = int(now) // 60 * 60
        if self.minute is not None and minute != self.minute:
            self._flush()
        self.minute = minute
        for key, (cpu, mem, creq, mreq, pods) in rows.items():
            a = self.acc.setdefault(key, [0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0])
            a[0] += 1
            a[1] += cpu
            a[2] = max(a[2], cpu)
            a[3] += mem
            a[4] = max(a[4], mem)
            a[5] += creq
            a[6] += mreq
            a[7] = max(a[7], pods)

    def _flush(self):
        rows = [(k, self.minute, a[1] / a[0], a[2], a[3] / a[0], a[4], a[5] / a[0], a[6] / a[0], a[7])
                for k, a in self.acc.items()]
        self.acc = {}
        db = self._open()
        with db:
            db.executemany("INSERT OR REPLACE INTO minute VALUES(?,?,?,?,?,?,?,?,?)", rows)
            db.executemany("""INSERT INTO hour VALUES(?,?,1,?,?,?,?,?,?,?) ON CONFLICT(bucket, ts) DO UPDATE SET
                n=n+1, cpu=cpu+excluded.cpu, cpu_max=max(cpu_max, excluded.cpu_max), mem=mem+excluded.mem,
                mem_max=max(mem_max, excluded.mem_max), cpu_req=cpu_req+excluded.cpu_req,
                mem_req=mem_req+excluded.mem_req, pods=max(pods, excluded.pods)""",
                           [(r[0], r[1] // 3600 * 3600) + r[2:] for r in rows])
            if time.time() - self.last_prune > 3600:
                self.last_prune = time.time()
                db.execute("DELETE FROM minute WHERE ts < ?", (int(time.time()) - MINUTE_RETENTION_DAYS * 86400,))
        db.close()

    # The register of containers: every piece of work that has been on the cluster since recording began, with whose
    # bucket it is in, what kind of thing it is, and when it was first and last seen. It is what "old containers" reads.
    PURPOSES = ("project", "test", "learning", "other")

    def seen(self, now, works):
        """works: key -> (ns, name, bucket, bucket kind, type, image, uses a GPU). Written once a minute."""
        if not works or now - getattr(self, "last_seen", 0) < 55:
            return
        self.last_seen = now
        db = self._open()
        with db:
            db.executemany("INSERT INTO works(key, ns, name, bucket, bkind, type, image, gpu, first, last) VALUES(?,?,?,?,?,?,?,?,?,?) "
                           "ON CONFLICT(key) DO UPDATE SET bucket=excluded.bucket, bkind=excluded.bkind, type=excluded.type, "
                           "image=excluded.image, gpu=max(gpu, excluded.gpu), last=excluded.last",
                           [(k,) + tuple(v[:6]) + (int(bool(v[6])), int(now), int(now)) for k, v in works.items()])
        db.close()

    def works_of(self, buckets):
        """Every container these buckets have run, running ones first, then the most recently seen."""
        buckets, now = sorted(set(buckets)), int(time.time())
        if not buckets:
            return []
        db = self._open()
        try:
            marks = ",".join("?" * len(buckets))
            rows = db.execute("SELECT key, ns, name, bucket, bkind, type, image, gpu, first, last, purpose FROM works WHERE bucket IN (%s) "
                              "ORDER BY last DESC LIMIT 400" % marks, buckets).fetchall()
            use = {}
            for i in range(0, len(rows), 200):
                keys = [r[0] for r in rows[i:i + 200]]
                for k, cpu, peak in db.execute("SELECT bucket, SUM(cpu), MAX(cpu_max) FROM hour WHERE bucket IN (%s) GROUP BY bucket" % ",".join("?" * len(keys)), keys):
                    use[k] = (cpu, peak)
        finally:
            db.close()
        return [{"key": r[0], "ns": r[1], "name": r[2], "bucket": r[3], "bucket_kind": r[4], "type": r[5], "image": r[6], "gpu": bool(r[7]),
                 "first": r[8], "last": r[9], "purpose": r[10] or "", "active": now - r[9] < 180,
                 "core_hours": round((use.get(r[0]) or (0, 0))[0] / 60, 2), "peak_cpu": round((use.get(r[0]) or (0, 0))[1] or 0, 2)} for r in rows]

    def set_purpose(self, key, purpose):
        db = self._open()
        with db:
            db.execute("UPDATE works SET purpose=? WHERE key=?", (purpose, key))
        db.close()

    def work_bucket(self, key):
        db = self._open()
        row = db.execute("SELECT bucket FROM works WHERE key=?", (key,)).fetchone()
        db.close()
        return row[0] if row else None

    def query(self, bucket, rng):
        """Series for one bucket (or the cluster) on a common time grid, plus totals for the period."""
        now = int(time.time())
        db = self._open()
        try:
            first = db.execute("SELECT MIN(ts) FROM hour WHERE bucket=?", (CLUSTER_KEY,)).fetchone()[0]
            first_min = db.execute("SELECT MIN(ts) FROM minute WHERE bucket=?", (CLUSTER_KEY,)).fetchone()[0]
            if first is not None and first_min is not None and first_min - first < 3600:
                first = first_min  # the exact minute recording began, while minute detail still covers it
            if first is None:
                return {"bucket": bucket, "range": rng, "recording_since": None, "points": [], "summary": None, "top": []}
            start = first if rng == "all" else max(first, now - RANGES[rng])
            use_min = now - start <= 2 * 86400
            # both tables hold per-minute sums once n is accounted for, so one query shape serves both
            table, n, base = ("minute", "1", 60) if use_min else ("hour", "n", 3600)
            step = base * max(1, -(-(now - start) // (base * 240)))
            sql = ("SELECT ts/{s}*{s} g, SUM({n}), SUM(cpu), MAX(cpu_max), SUM(mem), MAX(mem_max), SUM(cpu_req),"
                   " SUM(mem_req), MAX(pods) FROM {t} WHERE bucket=? AND ts>=? GROUP BY g ORDER BY g")
            sql = sql.format(s=step, n=n, t=table)
            grid = {r[0]: r for r in db.execute(sql, (CLUSTER_KEY, start - start % step))}
            own = grid if bucket == CLUSTER_KEY else {r[0]: r for r in db.execute(sql, (bucket, start - start % step))}
            points, tot_n, tot_cpu, tot_mem, peak_cpu, peak_mem, active = [], 0, 0.0, 0.0, 0.0, 0.0, 0
            for g in range(start - start % step, now + 1, step):
                c = grid.get(g)
                if not c:
                    points.append([g, None, None, None, None, None, None])
                    continue
                r, k = own.get(g), c[1]  # k = minutes recorded in this cell
                if r:
                    points.append([g, round(r[2] / k, 3), round(r[3], 3), int(r[4] / k), round(r[6] / k, 3),
                                   int(r[7] / k), r[8]])
                    tot_cpu += r[2]
                    tot_mem += r[4]
                    peak_cpu, peak_mem = max(peak_cpu, r[3]), max(peak_mem, r[5])
                    active += r[1]
                elif bucket.startswith("node:"):  # a node with no reading was down or not yet tracked
                    points.append([g, None, None, None, None, None, None])
                    continue
                else:
                    points.append([g, 0, 0, 0, 0, 0, 0])
                tot_n += k
            summary = {"core_hours": round(tot_cpu / 60, 2), "avg_cpu": round(tot_cpu / tot_n, 3) if tot_n else 0,
                       "avg_mem": int(tot_mem / tot_n) if tot_n else 0, "peak_cpu": round(peak_cpu, 3),
                       "peak_mem": int(peak_mem), "active_pct": round(active / tot_n * 100, 1) if tot_n else 0,
                       "recorded_minutes": tot_n, "from": start, "to": now,
                       "asked_from": None if rng == "all" else now - RANGES[rng]}
            top = []
            if bucket == CLUSTER_KEY:
                top = [{"id": r[0], "core_hours": round(r[1] / 60, 2), "peak_cpu": round(r[2], 2),
                        "avg_mem": int(r[3] / tot_n) if tot_n else 0, "active_pct": round(r[4] / tot_n * 100, 1) if tot_n else 0}
                       for r in db.execute("SELECT bucket, SUM(cpu), MAX(cpu_max), SUM(mem), SUM({n}) FROM {t} WHERE ts>=? AND bucket!=? AND bucket NOT LIKE 'node:%' AND bucket NOT LIKE 'work:%'"
                                           " GROUP BY bucket ORDER BY 2 DESC LIMIT 25".format(n=n, t=table),
                                           (start - start % step, CLUSTER_KEY))]
            return {"bucket": bucket, "range": rng, "step": step, "recording_since": first, "points": points,
                    "summary": summary, "top": top}
        finally:
            db.close()


STORE = Store(DATA_DIR)
COLLECTOR = Collector()


class PeerCache:
    """Pulls each peer dashboard's own snapshot so this one can show the other clusters too.
    Independent by design: a peer being down only greys out that cluster, never this one."""

    def __init__(self, peers):
        self.peers = [p for p in peers if p.get("name") and p.get("url")]
        self.cache = {}  # name -> {"snapshot": adm_dict, "ts": fetched_at, "ok": bool, "error": str}

    @staticmethod
    def _slug(name):
        return re.sub(r"\W+", "-", name.lower()).strip("-")

    def receive(self, name, snapshot):
        """A peer that cannot be reached pushed its snapshot to us."""
        snapshot["cluster_name"] = name
        self._good(name, snapshot, pushed=True)

    # -- what we last heard from each peer, kept on disk so it is still shown after that cluster (or we) restart

    def _file(self, name):
        return os.path.join(DATA_DIR, "peer-%s.json" % self._slug(name))

    def _good(self, name, snapshot, pushed=False):
        now = time.time()
        old = self.cache.get(name, {})
        self.cache[name] = {"snapshot": snapshot, "ts": now, "ok": True, "error": None, "status": 200, "pushed": pushed,
                            "saved": old.get("saved", 0)}
        if snapshot.get("ready") and now - old.get("saved", 0) > 30:
            try:
                tmp = self._file(name) + ".tmp"
                with open(tmp, "w") as f:
                    json.dump({"ts": now, "snapshot": snapshot}, f, separators=(",", ":"))
                os.replace(tmp, self._file(name))
                self.cache[name]["saved"] = now
            except Exception as e:
                print("could not save the last readings of %s: %s" % (name, e), flush=True)

    def _bad(self, name, status, error):
        """A failed check. Readings that still arrive another way (pushed) keep the peer marked as fine."""
        c = self.cache.setdefault(name, {})
        c.update(status=status, probe_error=error)
        if time.time() - c.get("ts", 0) > 60:
            c.update(ok=False, error=error)
            c.setdefault("down_since", time.time())

    def load(self):
        for p in self.peers:
            try:
                with open(self._file(p["name"])) as f:
                    d = json.load(f)
                self.cache[p["name"]] = {"snapshot": d["snapshot"], "ts": d["ts"], "ok": False, "error": "not checked yet", "saved": d["ts"]}
            except Exception:
                pass

    @staticmethod
    def why(status, error):
        """A plain guess at why a cluster's dashboard is not answering, from how the last check failed."""
        e = (error or "").lower()
        if status in (401,):
            return "it refused our shared secret (401): the two dashboards no longer have the same PEER_TOKEN"
        if status in (403, 429):
            return "the request was refused (%d): usually Cloudflare blocking or rate-limiting the check, while the cluster itself may be fine" % status
        if status in (502, 503, 504, 520, 521, 522, 523, 524, 530):
            return "Cloudflare could not reach it (%d): usually that cluster's tunnel, its control node, or the dashboard itself is down or restarting" % status
        if status and status >= 500:
            return "its dashboard answered with an error (%d)" % status
        if status == 200:
            return "its dashboard answers but cannot read its own cluster: usually the cluster's control node (API server) is down"
        if "timed out" in e or "timeout" in e:
            return "no answer in time: usually the network between the sites, or the cluster's tunnel"
        if "name or service not known" in e or "nodename" in e or "resolution" in e:
            return "its address does not resolve (DNS)"
        if "refused" in e or "reset" in e:
            return "the connection was cut: usually the tunnel or the network in between"
        return "the reason is not known yet" + (" (%s)" % error[:80] if error else "")

    def run_forever(self):
        while (self.peers or PUSH_TO) and PEER_TOKEN:
            for p in self.peers:
                if p.get("url") == "demo":  # placeholder data from a mounted file (for previewing the layout)
                    try:
                        slug = re.sub(r"\W+", "-", p["name"].lower()).strip("-")
                        with open(os.path.join(HERE, "demo-peers", slug + ".json")) as f:
                            snap = json.load(f)
                        snap["cluster_name"] = p["name"]
                        self.cache[p["name"]] = {"snapshot": snap, "ts": time.time(), "ok": True, "error": None}
                    except Exception as e:
                        self.cache[p["name"]] = {"ok": False, "error": "demo: %s" % e}
                    continue
                try:
                    req = urllib.request.Request(p["url"].rstrip("/") + "/api/peer",
                                                 headers={"Authorization": "Bearer " + PEER_TOKEN, "Accept-Encoding": "gzip",
                                                          "User-Agent": "cluster-watch-peer/1.0"})
                    resp = urllib.request.urlopen(req, timeout=12)
                    body = resp.read()
                    if resp.headers.get("Content-Encoding") == "gzip":
                        body = gzip.decompress(body)
                    snap = json.loads(body)
                    if snap.get("ready"):
                        self._good(p["name"], snap)
                    else:  # the dashboard is up but has nothing to show: keep what we had
                        self._bad(p["name"], 200, "dashboard up, cluster not readable: %s" % str(snap.get("error", ""))[:120])
                except urllib.error.HTTPError as e:
                    self._bad(p["name"], e.code, "HTTP %d" % e.code)
                except Exception as e:
                    self._bad(p["name"], None, "%s: %s" % (type(e).__name__, e))
            self._push()
            time.sleep(max(5, POLL_SECONDS * 2))

    def _push(self):
        """Send our own snapshot to any dashboards that cannot reach us (reverse of fetching)."""
        if not PUSH_TO:
            return
        with COLLECTOR.lock:
            adm = COLLECTOR.adm_obj
        if not adm.get("ready"):
            return
        body = json.dumps({"name": CLUSTER_NAME, "snapshot": adm}, separators=(",", ":")).encode()
        for url in PUSH_TO:
            try:
                req = urllib.request.Request(url.rstrip("/") + "/api/peer", data=body, method="POST",
                                             headers={"Authorization": "Bearer " + PEER_TOKEN, "Content-Type": "application/json",
                                                      "User-Agent": "cluster-watch-peer/1.0"})
                urllib.request.urlopen(req, timeout=12)
            except Exception as e:
                print("push to %s failed: %s: %s" % (url, type(e).__name__, e), flush=True)

    def list(self):
        """The cluster switcher: this cluster first, then every peer we know (configured or pushed)."""
        out = [{"id": CLUSTER_ID, "name": CLUSTER_NAME, "self": True, "ok": COLLECTOR.adm_obj.get("ready", False), "url": PUBLIC_URL}]
        urls = {p["name"]: p["url"].rstrip("/") for p in self.peers if str(p.get("url", "")).startswith("https://")}
        now = time.time()
        seen = {CLUSTER_ID}
        configured = [p["name"] for p in self.peers]
        names = configured + [n for n in self.cache if n not in configured]
        for name in names:
            cid = self._slug(name)
            if cid in seen:
                continue
            c = self.cache.get(name, {})
            age_s = (now - c["ts"]) if c.get("ts") else None
            # a pushed peer we have not heard from in 5 min is forgotten (e.g. after a rename)
            if name not in configured and (age_s is None or age_s > 300):
                self.cache.pop(name, None)
                continue
            seen.add(cid)
            fresh = c.get("ok") and age_s is not None and age_s < 120
            if not fresh and c.get("ts"):
                c.setdefault("down_since", c["ts"])
            out.append({"id": cid, "name": name, "self": False, "ok": bool(fresh),
                        "last": int(c["ts"]) if c.get("ts") else None, "has_data": bool(c.get("snapshot")),
                        "status": None if fresh else c.get("status"),
                        "reason": None if fresh else self.why(c.get("status"), c.get("probe_error") or c.get("error")),
                        "url": str((c.get("snapshot") or {}).get("public_url") or urls.get(name, ""))[:200],
                        "age": int(now - c["ts"]) if c.get("ts") else None,
                        "error": c.get("error") if not fresh else None})
        return out

    def get(self, cluster_id):
        """The cached admin snapshot for a peer, by its id, or None."""
        for name in self.cache:
            if self._slug(name) == cluster_id:
                return self.cache.get(name)
        return None


PEERCACHE = PeerCache(PEERS)
PEERCACHE.load()


def merge_clusters(own, parts):
    """One view over every cluster: totals added up, machines and GPUs listed together. `own` is what this
    person may see of this cluster; `parts` is [(cluster entry, what they may see of that peer)]."""
    out = dict(own)
    tot = dict(own.get("cluster") or {})
    tot["gpus"] = list(tot.get("gpus") or [])
    nodes, buckets = list(own.get("nodes") or []), list(own.get("buckets") or [])
    for entry, snap in parts:
        c = snap.get("cluster") or {}
        for k, v in c.items():
            if isinstance(v, bool):
                tot[k] = bool(tot.get(k)) or v
            elif isinstance(v, (int, float)):
                tot[k] = round((tot.get(k) or 0) + v, 2) if isinstance(v, float) else (tot.get(k) or 0) + v
        tot["gpus"] += c.get("gpus") or []
        nodes += [dict(n, cluster=entry["name"]) for n in snap.get("nodes") or []]
        buckets += [dict(b, id="%s:%s" % (entry["id"], b["id"]), name="%s · %s" % (b.get("name", b["id"]), entry["name"]), cluster=entry["name"])
                    for b in snap.get("buckets") or []]
    out.update(cluster=tot, nodes=nodes, buckets=buckets, all=True, cluster_id="all", cluster_name="All clusters")
    return out

# ---------------------------------------------------------------- people, sign-in, audit


class Auth:
    """E-mail one-time codes, sessions, who owns which bucket, and a log of who looked at what."""

    def __init__(self, path):
        self.path = path
        db = self._open()
        db.executescript("""
            CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
            CREATE TABLE IF NOT EXISTS otp(email TEXT PRIMARY KEY, hash TEXT, expires INTEGER, attempts INTEGER, sent INTEGER);
            CREATE TABLE IF NOT EXISTS people(email TEXT PRIMARY KEY, first_seen INTEGER, last_seen INTEGER, logins INTEGER);
            CREATE TABLE IF NOT EXISTS owners(email TEXT, bucket TEXT, added_by TEXT, added INTEGER, PRIMARY KEY(email, bucket));
            CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, email TEXT, action TEXT, detail TEXT, ip TEXT);
            CREATE TABLE IF NOT EXISTS claims(id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT, namespace TEXT, reason TEXT, status TEXT,
                created INTEGER, decided_by TEXT, decided INTEGER);
            CREATE TABLE IF NOT EXISTS spaces(email TEXT, namespace TEXT, added_by TEXT, added INTEGER, PRIMARY KEY(email, namespace));
        """)
        cols = [r[1] for r in db.execute("PRAGMA table_info(people)")]
        if "name" not in cols:
            db.execute("ALTER TABLE people ADD COLUMN name TEXT")
        if "github_id" not in cols:
            db.execute("ALTER TABLE people ADD COLUMN github_id INTEGER")
            db.execute("ALTER TABLE people ADD COLUMN github_login TEXT")
        if "verified" not in [r[1] for r in db.execute("PRAGMA table_info(people)")]:
            db.execute("ALTER TABLE people ADD COLUMN verified INTEGER")   # when the address last proved itself with a code
            db.execute("UPDATE people SET verified=last_seen WHERE verified IS NULL")
        db.execute("CREATE UNIQUE INDEX IF NOT EXISTS people_github ON people(github_id)")
        db.execute("CREATE UNIQUE INDEX IF NOT EXISTS people_name ON people(name)")
        row = db.execute("SELECT v FROM meta WHERE k='secret'").fetchone()
        if not row:
            row = (secrets.token_hex(32),)
            with db:
                db.execute("INSERT INTO meta VALUES('secret', ?)", row)
        db.close()
        self.key = bytes.fromhex(row[0])  # kept on disk so a restart does not sign everyone out
        self.lock = threading.Lock()
        self.recent = collections.defaultdict(lambda: collections.deque(maxlen=700))  # ip -> request times

    def _open(self):
        return sqlite3.connect(self.path, timeout=10)

    def _sign(self, text):
        return hmac.new(self.key, text.encode(), "sha256").hexdigest()

    # -- rules

    @staticmethod
    def allowed(email):
        if not re.fullmatch(r"[a-z0-9._%+-]{1,64}@[a-z0-9.-]{1,180}\.[a-z]{2,}", email):
            return False
        return email in ADMIN_EMAILS or email.rsplit("@", 1)[1] in ALLOWED_DOMAINS

    def throttled(self, ip, limit=200, window=600):
        # A whole campus can sit behind one address, so this cap is only a flood guard. The real
        # protection is per address: one code a minute, five tries per code.
        with self.lock:
            q, now = self.recent[ip], time.time()
            q.append(now)
            return sum(1 for t in q if t > now - window) > limit

    def log(self, email, action, detail="", ip="automatic"):
        db = self._open()
        with db:
            db.execute("INSERT INTO audit(ts, email, action, detail, ip) VALUES(?,?,?,?,?)",
                       (int(time.time()), email, action, detail[:200], ip[:60]))
            db.execute("DELETE FROM audit WHERE id < (SELECT MAX(id) FROM audit) - 50000")
        db.close()

    # -- one-time codes

    def request_code(self, email, ip):
        """Returns (ok, message). Sends a fresh code unless one went out in the last minute."""
        now = int(time.time())
        db = self._open()
        try:
            row = db.execute("SELECT sent FROM otp WHERE email=?", (email,)).fetchone()
            if row and now - row[0] < OTP_RESEND_SECONDS:
                return False, "A code was just sent. Wait a minute before asking for another."
            code = "%06d" % secrets.randbelow(10**6)
            with db:
                db.execute("INSERT OR REPLACE INTO otp VALUES(?,?,?,0,?)",
                           (email, self._sign(email + ":" + code), now + OTP_MINUTES * 60, now))
        finally:
            db.close()
        try:
            send_code(email, code)
        except Exception as e:
            print("mail to %s failed: %s: %s" % (email, type(e).__name__, e), flush=True)
            db = self._open()
            with db:
                db.execute("DELETE FROM otp WHERE email=?", (email,))
            db.close()
            return False, "The code could not be e-mailed. Tell an admin; nothing is wrong with your address."
        self.log(email, "code requested", "", ip)
        return True, "sent"

    def verify_code(self, email, code, ip):
        now = int(time.time())
        db = self._open()
        try:
            row = db.execute("SELECT hash, expires, attempts FROM otp WHERE email=?", (email,)).fetchone()
            if not row or row[1] < now:
                return False, "That code has expired. Ask for a new one."
            if row[2] >= OTP_ATTEMPTS:
                return False, "Too many wrong tries. Ask for a new code."
            if not hmac.compare_digest(row[0], self._sign(email + ":" + code)):
                with db:
                    db.execute("UPDATE otp SET attempts=attempts+1 WHERE email=?", (email,))
                return False, "That code is not right."
            with db:
                db.execute("DELETE FROM otp WHERE email=?", (email,))
                db.execute("""INSERT INTO people(email, first_seen, last_seen, logins, verified) VALUES(?,?,?,1,?)
                    ON CONFLICT(email) DO UPDATE SET last_seen=excluded.last_seen, logins=logins+1, verified=excluded.verified""", (email, now, now, now))
        finally:
            db.close()
        self.log(email, "signed in", "", ip)
        if self.name_of(email):
            PROV.ensure(email)
        if self.github_of(email):
            GATE.allow(self.github_of(email), email)
        return True, "ok"

    # -- the short name people pick once; it becomes their namespace and what everyone reads

    NAME_RE = re.compile(r"[a-z][a-z0-9-]{1,18}[a-z0-9]")
    RESERVED = {"admin", "administrator", "root", "system", "platform", "cluster", "kube", "default", "nst", "nstsdc",
                "rancher", "cattle", "test", "null", "none", "everyone", "others"}

    def github_of(self, email):
        db = self._open()
        row = db.execute("SELECT github_id FROM people WHERE email=?", (email,)).fetchone()
        db.close()
        return (row[0] if row else None) or 0

    def auto_name(self, email, ip):
        """A name for someone who has no GitHub account to take it from (admins, or GitHub not set up): from the address."""
        base = re.sub(r"[^a-z0-9-]", "-", email.split("@")[0].lower())
        base = re.sub(r"-{2,}", "-", base).strip("-")
        if not base[:1].isalpha():
            base = "u" + base
        base = (base + "-nst" if len(base) < 3 else base)[:20].strip("-")
        for cand in [base] + ["%s-%d" % (base[:17].strip("-"), i) for i in range(2, 60)]:
            err = self.set_name(email, cand, ip)
            if not err or "taken" not in err:
                return err
        return "no free name"

    def touch(self, email):
        """A signed-in address always has a record here, even if it was removed while their session was still valid;
        without one, a chosen name or a GitHub link would be accepted and then silently lost."""
        db = self._open()
        try:
            if not db.execute("SELECT 1 FROM people WHERE email=?", (email,)).fetchone():
                now = int(time.time())
                with db:
                    db.execute("INSERT OR IGNORE INTO people(email, first_seen, last_seen, logins, verified) VALUES(?,?,?,0,0)", (email, now, now))
        finally:
            db.close()

    def name_of(self, email):
        db = self._open()
        row = db.execute("SELECT name FROM people WHERE email=?", (email,)).fetchone()
        db.close()
        return (row[0] if row else None) or ""

    def names(self):
        db = self._open()
        out = {r[0]: r[1] for r in db.execute("SELECT email, name FROM people WHERE name IS NOT NULL")}
        db.close()
        return out

    def set_name(self, email, name, ip, need_github=False):
        """Returns an error message, or None when the name is now theirs."""
        name = name.strip().lower()
        if self.name_of(email):
            return "You already have a name. Ask an admin if it needs changing."
        if need_github and GITHUB.web_on() and email not in ADMIN_EMAILS:
            # Signing up takes both: the institute e-mail proves who they are, GitHub is the second way in.
            db = self._open()
            linked = db.execute("SELECT github_id FROM people WHERE email=?", (email,)).fetchone()
            db.close()
            if not linked or not linked[0]:
                return "Connect your GitHub account first (step 1), then choose your name."
        if not self.NAME_RE.fullmatch(name) or "--" in name:
            return "Use 3 to 20 lowercase letters, digits or dashes, starting with a letter."
        snap = COLLECTOR.adm_obj
        if not snap.get("ready"):
            return "The cluster is not answering yet, so the name cannot be checked. Try again in a moment."
        taken = set(self.RESERVED) | set(self.names().values())
        for b in snap["buckets"]:  # never collide with, or merge into, something that already exists
            taken.add(b["id"])
            taken.update(ns[2:] if ns.startswith("s-") else ns for ns in b["namespaces"])
        if name in taken:
            return "That name is taken. Try another, for example with your batch or campus added."
        where = FED.name_taken_elsewhere(email, name)
        if where:  # one name means one person on every cluster
            return "That name is taken by someone else on %s. Try another, for example with your batch or campus added." % where
        db = self._open()
        try:
            with db:
                if not db.execute("UPDATE people SET name=? WHERE email=?", (name, email)).rowcount:
                    return "Your sign-in has expired. Sign out and sign in again."
        except sqlite3.IntegrityError:
            return "That name is taken. Try another."
        finally:
            db.close()
        self.log(email, "name set", name, ip)
        PROV.ensure(email, vouched=not need_github)
        return None

    # -- sessions (signed, stateless)

    def make_session(self, email):
        body = base64.urlsafe_b64encode(email.encode()).decode() + "." + str(int(time.time()) + SESSION_HOURS * 3600)
        return body + "." + self._sign("session:" + body)

    def read_session(self, token):
        try:
            b64, exp, sig = token.split(".")
            if not hmac.compare_digest(sig, self._sign("session:" + b64 + "." + exp)) or int(exp) < time.time():
                return None
            email = base64.urlsafe_b64decode(b64.encode()).decode()
        except Exception:
            return None
        return email if self.allowed(email) else None  # a removed domain or admin loses access at once

    # -- ownership

    def buckets_of(self, email):
        db = self._open()
        mine = {r[0] for r in db.execute("SELECT bucket FROM owners WHERE email=?", (email,))}
        db.close()
        return mine | COLLECTOR.annotated.get(email, set())

    def link(self, email, bucket, on, by, ip):
        db = self._open()
        with db:
            if on:
                db.execute("INSERT OR IGNORE INTO owners VALUES(?,?,?,?)", (email, bucket, by, int(time.time())))
            else:
                db.execute("DELETE FROM owners WHERE email=? AND bucket=?", (email, bucket))
        db.close()
        self.log(by, "linked" if on else "unlinked", "%s -> %s" % (email, bucket), ip)

    def bucket_emails(self):
        """bucket id -> addresses of the people it belongs to."""
        out = collections.defaultdict(set)
        db = self._open()
        for email, bucket in db.execute("SELECT email, bucket FROM owners"):
            out[bucket].add(email)
        for email, ns in db.execute("SELECT email, namespace FROM accounts"):
            out[ns[2:]].add(email)
        db.close()
        for email, bids in COLLECTOR.annotated.items():
            for b in bids:
                out[b].add(email)
        return {b: sorted(v) for b, v in out.items()}

    def people(self):
        db = self._open()
        owned = collections.defaultdict(list)
        for email, bucket in db.execute("SELECT email, bucket FROM owners ORDER BY bucket"):
            owned[email].append({"bucket": bucket, "fixed": False})
        for email, bids in COLLECTOR.annotated.items():
            have = {o["bucket"] for o in owned[email]}
            owned[email].extend({"bucket": b, "fixed": True} for b in sorted(bids - have))
        seen = {r[0]: r for r in db.execute("SELECT email, first_seen, last_seen, logins, name, github_login, github_id FROM people")}
        accs = {r[0]: r[1] for r in db.execute("SELECT email, namespace FROM accounts")}
        rows = [{"email": e, "admin": e in ADMIN_EMAILS, "name": (seen[e][4] if e in seen else "") or "",
                 "institute": INSTITUTES.get(e.rpartition("@")[2], e.rpartition("@")[2]), "namespace": accs.get(e, ""),
                 "github_id": (seen[e][6] if e in seen else None) or 0,
                 "github": (seen[e][5] if e in seen else "") or "", "first_seen": seen[e][1] if e in seen else 0,
                 "last_seen": seen[e][2] if e in seen else 0, "logins": seen[e][3] if e in seen else 0,
                 "buckets": owned.get(e, [])} for e in sorted(set(seen) | set(owned) | ADMIN_EMAILS)]
        log = [{"ts": r[0], "email": r[1], "action": r[2], "detail": r[3], "ip": r[4]}
               for r in db.execute("SELECT ts, email, action, detail, ip FROM audit ORDER BY id DESC LIMIT 200")]
        db.close()
        return {"people": rows, "log": log}

    def rancher_accounts(self):
        """Everyone who can sign in to Rancher with GitHub, and whether we know which institute address they are.
        Read-only: it lists Rancher's users and matches them to the GitHub accounts people connected here."""
        db = self._open()
        known = {r[0]: (r[1], r[2] or "") for r in db.execute("SELECT github_id, email, name FROM people WHERE github_id IS NOT NULL")}
        db.close()
        for gid, (email, _, name) in FED.github_map()[0].items():   # identified on the other cluster counts here too
            known.setdefault(gid, (email, name))
        running = {b["id"]: b.get("running", 0) for b in COLLECTOR.adm_obj.get("buckets", [])}
        out, radmins = [], set()
        try:
            radmins = {b.get("userName") for b in kube_get("/apis/management.cattle.io/v3/globalrolebindings")["items"]
                       if b.get("globalRoleName") in ("admin", "restricted-admin")}
        except Exception:
            pass
        try:
            users = kube_get("/apis/management.cattle.io/v3/users")["items"]
        except Exception as e:
            print("rancher user list failed: %s" % e, flush=True)
            return out
        for u in users:
            gid = next((int(p.rsplit("/", 1)[1]) for p in u.get("principalIds") or []
                        if p.startswith(("githubapp_user://", "github_user://")) and p.rsplit("/", 1)[1].isdigit()), 0)
            if not gid:
                continue
            owned = sorted(COLLECTOR.rancher_owned.get(u["metadata"]["name"], set()) - {""})
            email, name = known.get(gid, ("", ""))
            last = (u["metadata"].get("labels") or {}).get("cattle.io/last-login", "")
            out.append({"rancher": u["metadata"]["name"], "shown_as": u.get("displayName") or u.get("username") or "", "github_id": gid,
                        "enabled": u.get("enabled") is not False, "admin": u["metadata"]["name"] in radmins,
                        "email": email, "name": name, "institute": INSTITUTES.get(email.rpartition("@")[2], "") if email else "",
                        "owns": owned, "running": sum(running.get(b, 0) for b in owned),
                        "last_login": int(last) if last.isdigit() else 0})
        out.sort(key=lambda r: (bool(r["email"]), -r["running"], -len(r["owns"]), r["shown_as"].lower()))
        return out


def send_code(email, code):
    if OTP_TO_LOG:
        print("OTP for %s: %s" % (email, code), flush=True)
        return
    if OTP_FILE and not SMTP_USER:
        with open(OTP_FILE, "a") as f:
            f.write("%s %s %s\n" % (time.strftime("%Y-%m-%d %H:%M:%S"), email, code))
        os.chmod(OTP_FILE, 0o600)
        return
    if not SMTP_HOST:
        raise RuntimeError("SMTP_HOST is not set")
    msg = EmailMessage()
    msg["Subject"] = "%s is your %s sign-in code" % (code, CLUSTER_NAME)
    msg["From"], msg["To"] = "%s <%s>" % (CLUSTER_NAME, SMTP_FROM), email
    msg.set_content("Your sign-in code for %s is:\n\n    %s\n\nIt works once and expires in %d minutes. "
                    "If you did not ask for it, ignore this message.\n" % (CLUSTER_NAME, code, OTP_MINUTES))
    ctx = ssl.create_default_context()
    if SMTP_PORT == 465:
        smtp = smtplib.SMTP_SSL(SMTP_HOST, SMTP_PORT, timeout=15, context=ctx)
    else:
        smtp = smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=15)
        smtp.starttls(context=ctx)
    with smtp:
        if SMTP_USER:
            smtp.login(SMTP_USER, SMTP_PASSWORD)
        smtp.send_message(msg)


AUTH = Auth(STORE.path)

# ---------------------------------------------------------------- automatic compute


def notify(email, subject, text):
    """Best-effort e-mail about the person's own namespace."""
    try:
        if OTP_TO_LOG or not SMTP_HOST or not SMTP_USER:
            print("MAIL (not sent, no mail account) to %s: %s" % (email, subject), flush=True)
            return
        msg = EmailMessage()
        msg["Subject"], msg["From"], msg["To"] = subject, "%s <%s>" % (CLUSTER_NAME, SMTP_FROM), email
        msg.set_content(text)
        ctx = ssl.create_default_context()
        smtp = smtplib.SMTP_SSL(SMTP_HOST, SMTP_PORT, timeout=15, context=ctx) if SMTP_PORT == 465 else smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=15)
        with smtp:
            if SMTP_PORT != 465:
                smtp.starttls(context=ctx)
            if SMTP_USER:
                smtp.login(SMTP_USER, SMTP_PASSWORD)
            smtp.send_message(msg)
    except Exception as e:
        print("notify %s failed: %s" % (email, e), flush=True)


def admin_list():
    """The admins a person can send a request to: address and the name they go by here."""
    return [{"email": e, "name": AUTH.name_of(e) or e.split("@")[0]} for e in sorted(ADMIN_EMAILS)]


def ask_admins(choice, subject, text, link):
    """Mail a request to the admin the person chose, or to all of them. The mail ends with a link that opens the
    dashboard on that request. Returns who it went to, as written into the request."""
    choice = str(choice or "").strip().lower()
    to = [choice] if choice in ADMIN_EMAILS else sorted(ADMIN_EMAILS)
    for admin in to:
        notify(admin, subject, "%s\n\nOpen it to approve or decline:\n%s\n\n%s" % (
            text, link, "It was sent to you only." if len(to) == 1 and len(ADMIN_EMAILS) > 1 else "It was sent to all admins; whoever answers first settles it."))
    return to[0] if len(to) == 1 and len(ADMIN_EMAILS) > 1 else "all admins"


class Provisioner:
    """Gives each verified address one namespace at the minimum quota, queues people when the cluster
    is full, applies approved boosts until they expire, and stops workloads nobody has used for weeks.

    It only ever writes to namespaces it created itself (label managed-by=cluster-watch)."""

    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        self.ask_lock = threading.Lock()
        self.failed = {}   # email -> (last provisioning error, when it was written down)
        db = self._open()
        db.executescript("""
            CREATE TABLE IF NOT EXISTS accounts(email TEXT PRIMARY KEY, namespace TEXT UNIQUE, status TEXT, created INTEGER,
                granted INTEGER, warned INTEGER DEFAULT 0, stopped INTEGER DEFAULT 0, applied TEXT DEFAULT '');
            CREATE TABLE IF NOT EXISTS requests(id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT, created INTEGER, cpu REAL, mem_gi REAL,
                gpu INTEGER, days INTEGER, keep_running INTEGER, urgent INTEGER, reason TEXT, status TEXT, decided_by TEXT,
                decided INTEGER, expires INTEGER);
        """)
        db.close()

    def _open(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        return db

    # -- naming and manifests

    @staticmethod
    def quota_spec(q):
        hard = {"requests.cpu": str(q["cpu"]), "requests.memory": "%gGi" % q["mem_gi"], "limits.cpu": str(q["cpu_lim"]),
                "limits.memory": "%gGi" % q["mem_lim_gi"], "requests.storage": "%dGi" % q["storage_gi"], "pods": str(q["pods"]),
                "persistentvolumeclaims": "5", "services.loadbalancers": "0", "services.nodeports": "0",
                "requests.nvidia.com/gpu": str(q["gpu"])}
        if GPU_MEM_MIB:
            hard["requests.nvidia.com/gpumem"] = str(q["gpu"] * GPU_MEM_MIB)
        return {"apiVersion": "v1", "kind": "ResourceQuota", "metadata": {"name": "student-quota"}, "spec": {"hard": hard}}

    def manifests(self, email, ns, q):
        owner = ns[2:]
        return [
            {"apiVersion": "v1", "kind": "Namespace", "metadata": {
                "name": ns, "annotations": {OWNER_EMAIL_ANNOTATION: email},
                "labels": {"nst.io/owner": owner, MANAGED_LABEL: "cluster-watch",
                           "pod-security.kubernetes.io/enforce": "baseline", "pod-security.kubernetes.io/warn": "restricted"}}},
            self.quota_spec(q),
            {"apiVersion": "v1", "kind": "LimitRange", "metadata": {"name": "student-defaults"}, "spec": {"limits": [{
                "type": "Container", "default": {"cpu": "500m", "memory": "512Mi"},
                "defaultRequest": {"cpu": "50m", "memory": "64Mi"}}]}},
            # Other people's pods cannot reach into this namespace; its own pods and the ingress can.
            {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy", "metadata": {"name": "own-namespace-only"},
             "spec": {"podSelector": {}, "policyTypes": ["Ingress"], "ingress": [
                 {"from": [{"podSelector": {}}]},
                 {"from": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}}}]}]}},
            {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": "u-" + owner}},
            {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "metadata": {"name": "owner-edit"},
             "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "nst-student-edit"},
             "subjects": [{"kind": "ServiceAccount", "name": "u-" + owner, "namespace": ns}]},
        ]

    _PATHS = {"ResourceQuota": "/api/v1/namespaces/%s/resourcequotas", "LimitRange": "/api/v1/namespaces/%s/limitranges",
              "ServiceAccount": "/api/v1/namespaces/%s/serviceaccounts",
              "NetworkPolicy": "/apis/networking.k8s.io/v1/namespaces/%s/networkpolicies",
              "RoleBinding": "/apis/rbac.authorization.k8s.io/v1/namespaces/%s/rolebindings"}

    def _apply(self, email, ns, q):
        """Create or update the namespace and its contents. In plan mode this only writes the log."""
        if PROVISION != "live":
            return
        for m in self.manifests(email, ns, q):
            if m["kind"] == "Namespace":
                try:
                    kube_send("POST", "/api/v1/namespaces", m)
                except urllib.error.HTTPError as e:
                    if e.code != 409:
                        raise
                    have = kube_get("/api/v1/namespaces/" + ns)["metadata"]
                    if (have.get("labels") or {}).get(MANAGED_LABEL) != "cluster-watch" or \
                            (have.get("annotations") or {}).get(OWNER_EMAIL_ANNOTATION) != email:
                        raise RuntimeError("namespace %s exists and is not ours; leaving it alone" % ns)
                continue
            base = self._PATHS[m["kind"]] % ns
            try:
                kube_send("POST", base, m)
            except urllib.error.HTTPError as e:
                if e.code != 409:
                    raise
                if m["kind"] == "ResourceQuota":  # the one object whose contents change over time
                    kube_send("PUT", base + "/" + m["metadata"]["name"], m)

    # -- accounts

    def quota_for(self, email, now=None):
        """Minimum quota, raised by any approved request that has not expired."""
        q, now = dict(MIN_QUOTA), now or time.time()
        db = self._open()
        rows = db.execute("SELECT * FROM requests WHERE email=? AND status='approved' AND expires>?", (email, now)).fetchall()
        db.close()
        keep = False
        for r in rows:
            q["cpu"], q["mem_gi"], q["gpu"] = max(q["cpu"], r["cpu"]), max(q["mem_gi"], r["mem_gi"]), max(q["gpu"], r["gpu"])
            keep = keep or bool(r["keep_running"])
        q["cpu_lim"], q["mem_lim_gi"] = max(q["cpu_lim"], q["cpu"] * 2), max(q["mem_lim_gi"], q["mem_gi"] * 2)
        hand = self.allowance(email)
        if hand:   # an admin set it by hand: that is the figure, whatever the automatic one would be
            q["cpu_lim"], q["mem_lim_gi"] = hand
            q["cpu"], q["mem_gi"] = hand[0] / 2, hand[1] / 2
            q["by_hand"] = True
        q["keep_running"] = keep
        q["storage_gi"] = max(q["storage_gi"], self.folder_gi(email) + 5)   # a bigger folder an admin gave, plus a little room
        return q

    # The most one person may use, set by an admin by hand. It replaces the automatic figure (the minimum, raised by
    # approved requests) until an admin puts it back to automatic. Work already running is never stopped by a lower
    # figure: it applies to what they start next.
    ALLOW_MAX = {"cpu": 64, "mem_gi": 256}
    _ALLOW_TABLE = "CREATE TABLE IF NOT EXISTS allowances(email TEXT PRIMARY KEY, cpu REAL, mem_gi REAL, by TEXT, ts INTEGER)"

    def allowance(self, email):
        db = self._open()
        try:
            db.execute(self._ALLOW_TABLE)
            row = db.execute("SELECT cpu, mem_gi FROM allowances WHERE email=?", (email,)).fetchone()
        finally:
            db.close()
        return (row[0], row[1]) if row else None

    def set_allowance(self, email, cpu, mem_gi, by, ip="", quiet=False):
        """An admin sets the most one person may use (cores, GiB), or puts it back to automatic (cpu None).
        Returns (error message or None, the quota now in force)."""
        db = self._open()
        try:
            acc = db.execute("SELECT namespace, status FROM accounts WHERE email=?", (email,)).fetchone()
            if not acc:
                return "That person has no namespace on %s yet." % CLUSTER_NAME, None
            if cpu is not None and not (1 <= cpu <= self.ALLOW_MAX["cpu"] and 1 <= mem_gi <= self.ALLOW_MAX["mem_gi"]):
                return "Choose from 1 to %d cores and from 1 to %d GiB." % (self.ALLOW_MAX["cpu"], self.ALLOW_MAX["mem_gi"]), None
            db.execute(self._ALLOW_TABLE)
            with db:
                if cpu is None:
                    db.execute("DELETE FROM allowances WHERE email=?", (email,))
                else:
                    db.execute("INSERT OR REPLACE INTO allowances VALUES(?,?,?,?,?)", (email, cpu, mem_gi, by, int(time.time())))
        finally:
            db.close()
        q = self.quota_for(email)
        if acc["status"] == "active":
            self._apply(email, acc["namespace"], q)
            self._set(email, applied=json.dumps(q, sort_keys=True))
        if not quiet:
            what = "back to automatic (%g cores, %g GiB)" % (q["cpu_lim"], q["mem_lim_gi"]) if cpu is None else "%g cores, %g GiB" % (cpu, mem_gi)
            AUTH.log(by, "admin: allowance set", "%s · %s" % (email, what), ip)
            AUTH.log(email, "an admin set your allowance", "%s · by %s" % (what, by), ip)
        return None, q

    def folder_gi(self, email):
        """Size of this person's saved folder: the standard size, unless an admin gave them a bigger one."""
        db = self._open()
        try:
            db.execute("CREATE TABLE IF NOT EXISTS folders(email TEXT PRIMARY KEY, gi INTEGER, by TEXT, ts INTEGER)")
            row = db.execute("SELECT gi FROM folders WHERE email=?", (email,)).fetchone()
        finally:
            db.close()
        return max(FOLDER_GI, row[0]) if row else FOLDER_GI

    def set_folder(self, email, gi, by, ip=""):
        """An admin gives someone a bigger saved folder. Folders only grow: shrinking one would lose files.
        Returns an error message, or None."""
        if not 1 <= gi <= FOLDER_MAX_GI:
            return "Choose a size from %d to %d GiB." % (FOLDER_GI, FOLDER_MAX_GI)
        db = self._open()
        acc = db.execute("SELECT namespace FROM accounts WHERE email=?", (email,)).fetchone()
        if not acc:
            db.close()
            return "That person has no namespace on %s yet." % CLUSTER_NAME
        ns, path = acc["namespace"], "/api/v1/namespaces/%s/persistentvolumeclaims/home" % acc["namespace"]
        tok, have = WORK._acc(email)[1], 0   # the folder is theirs: it is read and grown with their own access
        try:
            have = int(float(str(kube_as(tok, "GET", path)["spec"]["resources"]["requests"]["storage"]).replace("Gi", "")))
        except urllib.error.HTTPError as e:
            if e.code != 404:
                db.close()
                raise
        if have and gi < have:
            db.close()
            return "Their folder is already %d GiB. A folder can be made bigger, not smaller." % have
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS folders(email TEXT PRIMARY KEY, gi INTEGER, by TEXT, ts INTEGER)")
            db.execute("INSERT OR REPLACE INTO folders VALUES(?,?,?,?)", (email, gi, by, int(time.time())))
        db.close()
        q = self.quota_for(email)
        self._apply(email, ns, q)            # the namespace's storage limit first, or the bigger folder is refused
        self._set(email, applied=json.dumps(q, sort_keys=True))
        if have and gi > have:
            kube_as(tok, "PATCH", path, {"spec": {"resources": {"requests": {"storage": "%dGi" % gi}}}}, "application/merge-patch+json")
        AUTH.log(by, "admin: folder size set", "%s · %d GiB (was %s)" % (email, gi, "%d GiB" % have if have else "not created yet"), ip)
        notify(email, "Your saved folder on %s is now %d GiB" % (CLUSTER_NAME, gi), "An admin raised your saved folder to %d GiB. Nothing in it is touched. Press Restart once on the work that uses the folder and it shows the new size." % gi)
        return None

    @staticmethod
    def room():
        c = COLLECTOR.adm_obj.get("cluster") or {}
        return bool(c) and c["cpu_req"] + MIN_QUOTA["cpu"] <= c["cpu_cap"] * CAPACITY_LIMIT

    def has_account(self, email):
        db = self._open()
        row = db.execute("SELECT 1 FROM accounts WHERE email=?", (email,)).fetchone()
        db.close()
        return bool(row)

    def adopt_namespace(self, email, ns, by):
        """A student namespace from before the dashboard becomes this person's account here: it gets the dashboard's
        limited service account, their name is the namespace's, and nothing new is created."""
        owner = ns[2:]
        try:
            for path, obj in (
                ("/api/v1/namespaces/%s/serviceaccounts" % ns, {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": "u-" + owner}}),
                ("/apis/rbac.authorization.k8s.io/v1/namespaces/%s/rolebindings" % ns, {
                    "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
                    "metadata": {"name": "cluster-watch-" + owner, "labels": {MANAGED_LABEL: "cluster-watch"}},
                    "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "nst-student-edit"},
                    "subjects": [{"kind": "ServiceAccount", "name": "u-" + owner, "namespace": ns}]})):
                try:
                    kube_send("POST", path, obj)
                except urllib.error.HTTPError as e:
                    if e.code != 409:
                        raise
        except urllib.error.HTTPError as e:
            print("could not adopt %s for %s: %s %s" % (ns, email, e.code, e.read()[:200]), flush=True)
            return False
        now = int(time.time())
        db = self._open()
        try:
            with db:
                db.execute("INSERT INTO accounts(email, namespace, status, created, granted) VALUES(?,?,'active',?,?)", (email, ns, now, now))
        except sqlite3.IntegrityError:
            return False  # that namespace is already someone's account
        finally:
            db.close()
        db = AUTH._open()
        try:
            with db:
                db.execute("UPDATE people SET name=? WHERE email=? AND (name IS NULL OR name='')", (owner, email))
        except sqlite3.IntegrityError:
            pass
        finally:
            db.close()
        AUTH.log(email, "earlier namespace attached", "%s is now their account here (%s)" % (ns, by))
        return True

    def ensure(self, email, vouched=False):
        """Called at sign-in. Admins and people who already have a namespace here are left as they are.
        `vouched`: the other cluster's dashboard, where they signed up with both, answers for them."""
        if PROVISION == "off" or not AUTH.name_of(email):
            return
        if GITHUB.web_on() and not vouched and not AUTH.github_of(email) and email not in ADMIN_EMAILS:
            return  # signing up takes both e-mail and GitHub: until both are in, nothing is created
        with self.lock:
            db = self._open()
            try:
                if db.execute("SELECT 1 FROM accounts WHERE email=?", (email,)).fetchone():
                    return
                with db:
                    db.execute("INSERT INTO accounts(email, namespace, status, created, granted) VALUES(?,?,?,?,0)",
                               (email, "s-" + AUTH.name_of(email), "waiting", int(time.time())))
            finally:
                db.close()
        AUTH.log(email, "joined", "queued for a namespace")
        self.reconcile_one(email)
        if PROVISION == "live" and self.mine(email)["account"]["status"] == "waiting":
            notify(email, "You are in the queue for %s" % CLUSTER_NAME,
                   "The cluster is full right now, so your namespace could not be created yet. You are in the queue and it is "
                   "created automatically as soon as space frees up; we e-mail you the moment it is ready. Space frees when "
                   "other people finish, and work nobody has used for %g hours is being stopped to make room. "
                   "There is nothing you need to do." % PRESSURE_IDLE_HOURS)

    def queued(self):
        db = self._open()
        n = db.execute("SELECT COUNT(*) FROM accounts WHERE status='waiting'").fetchone()[0]
        db.close()
        return n

    def reconcile_one(self, email):
        db = self._open()
        acc = db.execute("SELECT * FROM accounts WHERE email=?", (email,)).fetchone()
        db.close()
        if not acc:
            return
        now, q = int(time.time()), self.quota_for(email)
        want = json.dumps(q, sort_keys=True)
        try:
            if acc["status"] == "waiting":
                if not self.room():
                    return
                self._apply(email, acc["namespace"], q)
                self._set(email, status="active", granted=now, applied=want)
                AUTH.log(email, "namespace granted" if PROVISION == "live" else "namespace planned",
                         "%s · %g cores, %g GiB" % (acc["namespace"], q["cpu"], q["mem_gi"]))
                if PROVISION == "live":
                  notify(email, "Your %s namespace is ready" % CLUSTER_NAME,
                         "Namespace %s is ready with %g cores and %g GiB of memory. Sign in to download your access file." % (
                             acc["namespace"], q["cpu"], q["mem_gi"]))
            elif acc["applied"] != want:  # a boost was approved or has run out
                self._apply(email, acc["namespace"], q)
                self._set(email, applied=want)
                AUTH.log(email, "quota set", "%s · %g cores, %g GiB, %d GPU" % (acc["namespace"], q["cpu"], q["mem_gi"], q["gpu"]))
            self.failed.pop(email, None)
        except Exception as e:
            # This runs on every pass, so a lasting problem (a namespace made by hand under their name, say) would be
            # written thousands of times a day and push everything else out of the access log. Write it when it first
            # happens or changes, and again once a day while it lasts.
            msg, now = "%s: %s" % (type(e).__name__, e), time.time()
            last = self.failed.get(email)
            if not last or last[0] != msg or now - last[1] > 86400:
                self.failed[email] = (msg, now)
                print("provision %s failed: %s" % (email, msg), flush=True)
                AUTH.log(email, "provisioning failed", str(e)[:150])

    def _set(self, email, **cols):
        db = self._open()
        with db:
            db.execute("UPDATE accounts SET %s WHERE email=?" % ",".join(k + "=?" for k in cols), list(cols.values()) + [email])
        db.close()

    # -- the loop: queue, expiries, idle namespaces

    def run_forever(self):
        while True:
            time.sleep(60)
            if PROVISION == "off" or not COLLECTOR.adm_obj.get("ready"):
                continue
            try:
                self.tick()
            except Exception as e:
                print("provisioner tick failed: %s: %s" % (type(e).__name__, e), flush=True)
            try:
                GATE.tick()
            except Exception as e:
                print("rancher gate tick failed: %s: %s" % (type(e).__name__, e), flush=True)

    def tick(self):
        now = int(time.time())
        db = self._open()
        with db:
            done = db.execute("SELECT id, email FROM requests WHERE status='approved' AND expires<=? AND decided_by NOT LIKE 'via %'", (now,)).fetchall()
            db.execute("UPDATE requests SET status='ended' WHERE status='approved' AND expires<=?", (now,))
        accounts = db.execute("SELECT * FROM accounts ORDER BY created").fetchall()
        db.close()
        for r in done:
            AUTH.log(r["email"], "boost ended", "request #%d; back to the minimum" % r["id"])
            notify(r["email"], "Your extra %s quota has ended" % CLUSTER_NAME, "Request #%d has run out and your namespace is back to the minimum quota." % r["id"])
        for acc in accounts:
            self.reconcile_one(acc["email"])
        for who in {r["email"] for r in done}:
            if not self.quota_for(who).get("gpu"):   # no approval left: `ssh gpu.<cluster>` closes until the next one
                WORK.gpu_ended(who)
        self._reclaim([a for a in accounts if a["status"] == "active"], now)
        try:
            self._halve([a for a in accounts if a["status"] == "active"], now)
        except Exception as e:
            print("halving unused grants failed: %s: %s" % (type(e).__name__, e), flush=True)
        try:
            self._give_back([a for a in accounts if a["status"] == "active"], now)
        except Exception as e:
            print("giving back halved grants failed: %s: %s" % (type(e).__name__, e), flush=True)
        try:
            self._fit_templates(now)
        except Exception as e:
            print("fitting halved apps failed: %s: %s" % (type(e).__name__, e), flush=True)

    def _fit_templates(self, now):
        """After a grant was halved, a container that restarts comes back with what it reserved before, which may no
        longer fit, and then it cannot start at all. Its CPU reservation is lowered to what is left, so it starts. It is
        down at that moment anyway, so nothing is interrupted."""
        if PROVISION != "live":
            return
        db = self._open()
        try:
            if "halved" not in [c[1] for c in db.execute("PRAGMA table_info(requests)")]:
                return
            spaces = [r[0] for r in db.execute("SELECT DISTINCT a.namespace FROM requests q JOIN accounts a ON a.email=q.email "
                                               "WHERE q.halved IS NOT NULL AND q.expires>?", (now,))]
        finally:
            db.close()
        for ns in spaces:
            quota = next((q for q in kube_get("/api/v1/namespaces/%s/resourcequotas" % ns)["items"]), None)
            if not quota:
                continue
            room = cpu_q(quota["status"].get("hard", {}).get("requests.cpu")) - cpu_q(quota["status"].get("used", {}).get("requests.cpu"))
            for rs in kube_get("/apis/apps/v1/namespaces/%s/replicasets" % ns)["items"]:
                stuck = [c for c in (rs.get("status") or {}).get("conditions", [])
                         if c.get("type") == "ReplicaFailure" and "exceeded quota" in (c.get("message") or "")]
                owner = next((o for o in rs["metadata"].get("ownerReferences", []) if o.get("kind") == "Deployment"), None)
                if not stuck or not owner or room <= 0.05:
                    continue
                dep_path = "/apis/apps/v1/namespaces/%s/deployments/%s" % (ns, owner["name"])
                tmpl = kube_get(dep_path)["spec"]["template"]["spec"]["containers"]
                want = sum(cpu_q(((c.get("resources") or {}).get("requests") or {}).get("cpu")) for c in tmpl)
                if not want or want <= room:
                    continue
                f, ctrs = room / want, []
                for c in tmpl:
                    res = json.loads(json.dumps(c.get("resources") or {}))
                    if (res.get("requests") or {}).get("cpu"):
                        res["requests"]["cpu"] = "%dm" % max(50, int(cpu_q(res["requests"]["cpu"]) * f * 1000))
                    ctrs.append({"name": c["name"], "resources": res})
                kube_send("PATCH", dep_path, {"spec": {"template": {"spec": {"containers": ctrs}}}}, "application/strategic-merge-patch+json")
                room = 0
                print("fitted %s/%s into its halved allowance" % (ns, owner["name"]), flush=True)

    HALVE_MAX_USE = 0.5   # a grant is "not being used" when their peak over the last hours stayed under half of it

    def _halve(self, accounts, now):
        """While somebody is waiting for space, take back half of extra compute that is not being used.

        A grant qualifies when it was approved at least PRESSURE_IDLE_HOURS ago, has not been halved before, and their
        peak CPU and memory over those hours stayed under half of it. It becomes half (never below the minimum, and never
        below what they actually used, with room to spare). A GPU is only taken back when no container of theirs holds
        one. What their running containers reserve is lowered in place, which Kubernetes does without restarting them,
        so the freed cores reach whoever is waiting at once. Memory they reserve is left alone: lowering it can kill a
        process. At most three people per pass, the least-used first."""
        snap = COLLECTOR.adm_obj
        if PROVISION != "live" or not (snap.get("cluster") or {}).get("pressure"):
            return
        buckets = {b["id"]: b for b in snap.get("buckets", [])}
        window = PRESSURE_IDLE_HOURS * 3600
        db = self._open()
        try:
            by_email = {a["email"]: a for a in accounts}
            self._grant_columns(db)
            rows = db.execute("SELECT * FROM requests WHERE status='approved' AND expires>? AND decided<=? AND halved IS NULL AND keep_running=0 "
                              "AND (given_back IS NULL OR given_back<=?)", (now, now - window, now - window)).fetchall()
            found = []
            for r in rows:
                acc = by_email.get(r["email"])
                if not acc or self.allowance(r["email"]):   # an admin set this person's figure by hand: leave it
                    continue
                owner = acc["namespace"][2:]
                peak_cpu, peak_mem = [max(v or 0 for v in vals) for vals in zip(*(
                    db.execute("SELECT MAX(cpu_max), MAX(mem_max) FROM %s WHERE bucket=? AND ts>=?" % t, (owner, now - window)).fetchone()
                    for t in ("minute", "hour")))]
                gib = peak_mem / 2 ** 30
                if peak_cpu >= r["cpu"] * self.HALVE_MAX_USE or gib >= r["mem_gi"] * self.HALVE_MAX_USE:
                    continue   # they are using it
                found.append((peak_cpu / max(r["cpu"], 0.1), r, acc, peak_cpu, gib))
        finally:
            db.close()
        for _, r, acc, peak_cpu, gib in sorted(found, key=lambda x: x[0])[:3]:
            b = buckets.get(acc["namespace"][2:]) or {}
            gpu_running = any(p.get("gpu") and p.get("phase") == "Running" for p in b.get("pods", []))
            cpu = max(MIN_QUOTA["cpu"], -(-r["cpu"] // 2), round(peak_cpu * 1.5 + 0.5))
            mem = max(MIN_QUOTA["mem_gi"], -(-r["mem_gi"] // 2), -(-gib * 1.3 // 1),
                      -(-(b.get("mem_req") or 0) / 2 ** 30 // 1))   # never under the memory their containers already reserve
            gpu = r["gpu"] if gpu_running else r["gpu"] // 2
            if (cpu, mem, gpu) == (r["cpu"], r["mem_gi"], r["gpu"]):
                continue   # half of it would be no less than what they already have
            before = "%g cores, %g GiB, %d GPU" % (r["cpu"], r["mem_gi"], r["gpu"])
            db = self._open()
            with db:
                db.execute("UPDATE requests SET cpu=?, mem_gi=?, gpu=?, halved=?, halved_from=? WHERE id=?",
                           (cpu, mem, gpu, int(now), before, r["id"]))
            db.close()
            freed = self._shrink_reservations(acc["namespace"], cpu)
            self.reconcile_one(acc["email"])
            after = "%g cores, %g GiB, %d GPU" % (cpu, mem, gpu)
            AUTH.log(acc["email"], "extra compute halved", "request #%d · %s → %s · peak use %.2f cores, %.1f GiB in the last %g hours · others were waiting%s" % (
                r["id"], before, after, peak_cpu, gib, PRESSURE_IDLE_HOURS, " · frees %.1f reserved cores now" % freed if freed else ""))
            notify(acc["email"], "Part of your extra %s compute was given to others" % CLUSTER_NAME,
                   "People are waiting for space on %s, and in the last %g hours your work used at most %.2f cores and %.1f GiB of "
                   "the %s you were given (request #%d). So it is now %s until it ends on %s.\n\nNothing was stopped: your "
                   "containers keep running. If you need the full amount again, ask for it on the dashboard and say what for." % (
                       CLUSTER_NAME, PRESSURE_IDLE_HOURS, peak_cpu, gib, before, r["id"], after,
                       time.strftime("%d %b %H:%M UTC", time.gmtime(r["expires"]))))

    GIVE_BACK_USE = 0.8      # a halved grant goes back to full when they use more than this share of it ...
    GIVE_BACK_MINUTES = 15   # ... in every minute of the last this-many minutes, and nobody is waiting

    @staticmethod
    def _grant_columns(db):
        cols = [c[1] for c in db.execute("PRAGMA table_info(requests)")]
        with db:
            for name, kind in (("halved", "INTEGER"), ("halved_from", "TEXT"), ("given_back", "INTEGER")):
                if name not in cols:
                    db.execute("ALTER TABLE requests ADD COLUMN %s %s" % (name, kind))

    def _give_back(self, accounts, now):
        """Undo a halving when the person needs the compute again and there is room for it.

        A halved grant goes back to what was approved (until the same end date) when nobody is waiting for space, their
        CPU or memory use stayed above GIVE_BACK_USE of the halved size in every minute of the last GIVE_BACK_MINUTES,
        and the cluster can take the cores it adds back without going over CAPACITY_LIMIT. It is then not halved again
        for PRESSURE_IDLE_HOURS. At most three people per pass, the busiest first."""
        snap = COLLECTOR.adm_obj
        c = snap.get("cluster") or {}
        if PROVISION != "live" or not c or c.get("pressure"):
            return
        spare = c["cpu_cap"] * CAPACITY_LIMIT - c["cpu_req"]
        by_email = {a["email"]: a for a in accounts}
        since = now - self.GIVE_BACK_MINUTES * 60
        db = self._open()
        try:
            self._grant_columns(db)
            rows = db.execute("SELECT * FROM requests WHERE status='approved' AND expires>? AND halved IS NOT NULL "
                              "AND halved_from IS NOT NULL", (now,)).fetchall()
            found = []
            for r in rows:
                acc = by_email.get(r["email"])
                m = re.match(r"([\d.]+) cores, ([\d.]+) GiB, (\d+) GPU", r["halved_from"] or "")
                if not acc or not m:
                    continue
                mins = db.execute("SELECT cpu, mem FROM minute WHERE bucket=? AND ts>=?", (acc["namespace"][2:], since)).fetchall()
                if len(mins) < self.GIVE_BACK_MINUTES * 2 // 3:   # too few readings to call it steady
                    continue
                cpu_share = min(x[0] or 0 for x in mins) / max(r["cpu"], 0.1)
                mem_share = min(x[1] or 0 for x in mins) / 2 ** 30 / max(r["mem_gi"], 0.1)
                busy = max(cpu_share, mem_share)
                if busy > self.GIVE_BACK_USE:
                    found.append((busy, r, acc, tuple(float(v) for v in m.groups()), cpu_share, mem_share))
        finally:
            db.close()
        for busy, r, acc, (cpu, mem, gpu), cpu_share, mem_share in sorted(found, key=lambda x: -x[0])[:3]:
            add = max(0.0, cpu - r["cpu"])
            if add > spare:
                continue   # no room for it yet; try again next pass
            spare -= add
            before = "%g cores, %g GiB, %d GPU" % (r["cpu"], r["mem_gi"], r["gpu"])
            db = self._open()
            with db:
                db.execute("UPDATE requests SET cpu=?, mem_gi=?, gpu=?, halved=NULL, halved_from=NULL, given_back=? WHERE id=?",
                           (cpu, mem, int(gpu), int(now), r["id"]))
            db.close()
            self.reconcile_one(acc["email"])
            after = r["halved_from"]
            AUTH.log(acc["email"], "extra compute given back", "request #%d · %s → %s · using %d%% of CPU, %d%% of memory for %d min · room on the cluster" % (
                r["id"], before, after, cpu_share * 100, mem_share * 100, self.GIVE_BACK_MINUTES))
            notify(acc["email"], "Your full extra %s compute is back" % CLUSTER_NAME,
                   "Your work has been using most of the halved allowance on %s, and there is room again, so request #%d is "
                   "back to %s until it ends on %s. Nothing was restarted." % (
                       CLUSTER_NAME, r["id"], after, time.strftime("%d %b %H:%M UTC", time.gmtime(r["expires"]))))

    def _shrink_reservations(self, ns, cpu_total):
        """Lower the CPU their running containers reserve so it fits cpu_total, in place, keeping each one's limit and
        never going under twice what it is using now. Returns the cores freed. Memory is not touched."""
        pods = [p for p in kube_get("/api/v1/namespaces/%s/pods" % ns)["items"] if (p.get("status") or {}).get("phase") == "Running"]
        use = {}
        try:
            for m in kube_get("/apis/metrics.k8s.io/v1beta1/namespaces/%s/pods" % ns)["items"]:
                for c in m.get("containers", []):
                    use[(m["metadata"]["name"], c["name"])] = cpu_q(c["usage"].get("cpu"))
        except Exception:
            pass
        ctrs = [(p, c, cpu_q(((c.get("resources") or {}).get("requests") or {}).get("cpu"))) for p in pods for c in p["spec"]["containers"]]
        have = sum(x[2] for x in ctrs)
        if have <= cpu_total or not have:
            return 0.0
        scale, freed = cpu_total / have, 0.0
        for p, c, req in ctrs:
            if not req:
                continue
            new = max(0.05, use.get((p["metadata"]["name"], c["name"]), 0) * 2, req * scale)
            if new >= req - 0.01:
                continue
            res = json.loads(json.dumps(c.get("resources") or {}))
            res.setdefault("requests", {})["cpu"] = "%dm" % int(new * 1000)
            try:
                kube_send("PATCH", "/api/v1/namespaces/%s/pods/%s/resize" % (ns, p["metadata"]["name"]),
                          {"spec": {"containers": [{"name": c["name"], "resources": res}]}}, "application/strategic-merge-patch+json")
                freed += req - new
            except Exception as e:
                print("resize %s/%s failed: %s: %s" % (ns, p["metadata"]["name"], type(e).__name__, e), flush=True)
        return freed

    def _reclaim(self, accounts, now):
        """Stop work nobody is using. Normally that takes days; while someone is waiting for space it
        takes hours, longest-unused first, and only as long as people are still waiting."""
        snap = COLLECTOR.adm_obj
        pressure = bool((snap.get("cluster") or {}).get("pressure"))
        buckets = {b["id"]: b for b in snap.get("buckets", [])}
        db = sqlite3.connect(self.path, timeout=10)
        idle = []
        for acc in accounts:
            owner = acc["namespace"][2:]
            b = buckets.get(owner)
            if not b or not b["running"] or acc["stopped"] or self.quota_for(acc["email"])["keep_running"]:
                if acc["warned"] and not acc["stopped"]:
                    self._set(acc["email"], warned=0)
                continue
            last = max(db.execute("SELECT MAX(ts) FROM hour WHERE bucket=? AND cpu/n > ?", (owner, IDLE_CPU)).fetchone()[0] or 0,
                       db.execute("SELECT MAX(ts) FROM minute WHERE bucket=? AND cpu > ?", (owner, IDLE_CPU)).fetchone()[0] or 0,
                       acc["granted"])
            if acc["warned"] and last > acc["warned"]:  # they came back and used it
                self._set(acc["email"], warned=0)
                continue
            idle.append(((now - last) / 3600.0, acc, b))
        db.close()
        stopped = 0
        for hours, acc, b in sorted(idle, key=lambda x: -x[0]):
            email, ns, days = acc["email"], acc["namespace"], hours / 24
            under = pressure and hours >= PRESSURE_IDLE_HOURS
            if acc["warned"] and not under and days < IDLE_WARN_DAYS:
                self._set(email, warned=0)  # the squeeze passed before it was stopped: a later one warns afresh
                continue
            if acc["warned"] and ((under and now - acc["warned"] >= PRESSURE_GRACE_MINUTES * 60 and stopped < 3) or days >= IDLE_STOP_DAYS):
                self._scale(ns, stop=True)
                self._set(email, stopped=now)
                stopped += 1
                how = "%d days" % days if days >= 2 else "%d hours" % hours
                AUTH.log(email, "stopped idle workloads", "%s · unused for %s%s · frees %g cores" % (
                    ns, how, " · others were waiting" if under else "", b["cpu_req"]))
                notify(email, "Your %s workloads were stopped" % CLUSTER_NAME,
                       "Nothing in %s has used any CPU for %s%s, so its workloads were scaled to zero. Your data and "
                       "settings are kept. Sign in and press Start again whenever you need them." % (
                           ns, how, " and other people were waiting for space" if under else ""))
            elif not acc["warned"] and (under or days >= IDLE_WARN_DAYS):
                self._set(email, warned=now)
                if under:
                    AUTH.log(email, "idle warning", "%s · unused for %d hours · others are waiting" % (ns, hours))
                    notify(email, "Use it or lose it: %s is full" % CLUSTER_NAME,
                           "The cluster is full and people are waiting. Nothing in %s has used any CPU for %d hours. "
                           "Unless it is used in the next %d minutes, its workloads will be scaled to zero to make room "
                           "(data kept, one click to start again). If it must stay running, ask for an exemption on the page." % (
                               ns, hours, PRESSURE_GRACE_MINUTES))
                else:
                    AUTH.log(email, "idle warning", "%s · unused for %d days" % (ns, days))
                    notify(email, "Your %s namespace looks unused" % CLUSTER_NAME,
                           "Nothing in %s has used any CPU for %d days. In %d more days its workloads will be scaled to zero "
                           "(data kept) so others can use the capacity." % (ns, days, IDLE_STOP_DAYS - IDLE_WARN_DAYS))

    def _scale(self, ns, stop):
        """Scale every deployment and statefulset in one of our namespaces to zero, or back."""
        if PROVISION != "live":
            return
        mark = "cluster-watch/replicas-before-stop"
        for kind in ("deployments", "statefulsets"):
            base = "/apis/apps/v1/namespaces/%s/%s" % (ns, kind)
            for item in kube_get(base)["items"]:
                name, before = item["metadata"]["name"], (item["metadata"].get("annotations") or {}).get(mark)
                if stop and item["spec"].get("replicas", 1) > 0:
                    patch = {"metadata": {"annotations": {mark: str(item["spec"].get("replicas", 1))}}, "spec": {"replicas": 0}}
                elif not stop and before is not None:
                    patch = {"metadata": {"annotations": {mark: None}}, "spec": {"replicas": int(before)}}
                else:
                    continue
                kube_send("PATCH", base + "/" + name, patch, "application/merge-patch+json")

    def wake(self, email):
        db = self._open()
        acc = db.execute("SELECT * FROM accounts WHERE email=?", (email,)).fetchone()
        db.close()
        if not acc or not acc["stopped"]:
            return False
        self._scale(acc["namespace"], stop=False)
        now = int(time.time())
        self._set(email, stopped=0, warned=0, granted=now)  # the idle clock starts again
        AUTH.log(email, "started workloads again", acc["namespace"])
        return True

    # -- requests for more

    def request(self, email, body):
        try:
            cpu = min(MAX_BOOST["cpu"], max(MIN_QUOTA["cpu"], float(body.get("cpu") or MIN_QUOTA["cpu"])))
            mem = min(MAX_BOOST["mem_gi"], max(MIN_QUOTA["mem_gi"], float(body.get("mem_gi") or MIN_QUOTA["mem_gi"])))
            gpu = min(MAX_BOOST["gpu"], max(0, int(body.get("gpu") or 0)))
            days = min(MAX_BOOST["days"], max(1, int(body.get("days") or 1)))
        except (TypeError, ValueError):
            return "Give numbers for cores, memory, GPUs and days."
        reason = str(body.get("reason", "")).strip()[:500]
        if len(reason) < 10:
            return "Say what the extra compute is for (a sentence is enough)."
        with self.ask_lock:  # two copies of one request arriving together must not both pass the check below
            db = self._open()
            try:
                if not db.execute("SELECT 1 FROM accounts WHERE email=?", (email,)).fetchone():
                    return "You do not have a namespace yet."
                # The same request sent again within two minutes (a double click, a page that sent twice) is the one already
                # filed: say it went through, file nothing new, and mail nobody a second time.
                if db.execute("SELECT 1 FROM requests WHERE email=? AND created>=? AND cpu=? AND mem_gi=? AND gpu=? AND days=? AND reason=?",
                              (email, int(time.time()) - 120, cpu, mem, gpu, days, reason)).fetchone():
                    return None
                if db.execute("SELECT COUNT(*) FROM requests WHERE email=? AND status='pending'", (email,)).fetchone()[0] >= 2:
                    return "You already have two requests waiting for an answer."
                with db:
                    rid = db.execute("INSERT INTO requests(email, created, cpu, mem_gi, gpu, days, keep_running, urgent, reason, status)"
                                     " VALUES(?,?,?,?,?,?,?,?,?,'pending')",
                                     (email, int(time.time()), cpu, mem, gpu, days, int(bool(body.get("keep_running"))),
                                      int(bool(body.get("urgent"))), reason)).lastrowid
            finally:
                db.close()
        sent = ask_admins(body.get("admin"), "%sCompute request from %s on %s" % ("Urgent: " if body.get("urgent") else "", AUTH.name_of(email) or email, CLUSTER_NAME),
                          "%s (%s) asks for %g cores, %g GiB of memory and %d GPU for %d days on %s.\n\nWhat it is for:\n%s" % (
                              AUTH.name_of(email) or email, email, cpu, mem, gpu, days, CLUSTER_NAME, reason),
                          "%s/#request=%d" % (PUBLIC_URL, rid))
        db = self._open()
        with db:
            if "asked" not in [c[1] for c in db.execute("PRAGMA table_info(requests)")]:
                db.execute("ALTER TABLE requests ADD COLUMN asked TEXT DEFAULT ''")
            db.execute("UPDATE requests SET asked=? WHERE id=?", (sent, rid))
        db.close()
        AUTH.log(email, "asked for more", "%g cores, %g GiB, %d GPU for %d days%s · sent to %s" % (cpu, mem, gpu, days, " · URGENT" if body.get("urgent") else "", sent))
        return None

    def decide(self, rid, approve, by):
        db = self._open()
        try:
            r = db.execute("SELECT * FROM requests WHERE id=? AND status='pending'", (rid,)).fetchone()
            if not r:
                return "That request has already been answered."
            now = int(time.time())
            with db:
                db.execute("UPDATE requests SET status=?, decided_by=?, decided=?, expires=? WHERE id=?",
                           ("approved" if approve else "declined", by, now, now + r["days"] * 86400 if approve else 0, rid))
        finally:
            db.close()
        AUTH.log(by, "approved request" if approve else "declined request", "#%d from %s" % (rid, r["email"]))
        notify(r["email"], "Your %s request was %s" % (CLUSTER_NAME, "approved" if approve else "declined"),
               "Request #%d (%g cores, %g GiB, %d GPU for %d days) was %s by %s." % (
                   rid, r["cpu"], r["mem_gi"], r["gpu"], r["days"], "approved" if approve else "declined", by))
        if approve:
            hand = self.allowance(r["email"])
            if hand and (hand[0] < r["cpu"] * 2 or hand[1] < r["mem_gi"] * 2):   # an approval is never silently smaller than asked
                self.set_allowance(r["email"], max(hand[0], r["cpu"] * 2), max(hand[1], r["mem_gi"] * 2), by, quiet=True)
            self.reconcile_one(r["email"])
        return None

    # -- views

    # A GPU approval counts on every cluster: the admins are the same people, and a person can only hold
    # a GPU on one cluster at a time anyway. Each dashboard keeps a copy of what the others approved.
    def gpu_grant(self, email):
        """What this cluster's own admins approved: (GPUs, when it runs out)."""
        db = self._open()
        r = db.execute("SELECT gpu, expires FROM requests WHERE email=? AND status='approved' AND expires>? AND gpu>0 "
                       "AND decided_by NOT LIKE 'via %' ORDER BY gpu DESC, expires DESC LIMIT 1", (email, time.time())).fetchone()
        db.close()
        return (r["gpu"], r["expires"]) if r else (0, 0)

    adopted = {}

    def adopt(self, email, force=False):
        """Bring what the other clusters' admins approved for this person up to date here: cores, memory and GPU, with
        the same end date. An approval is for the person, not for one cluster, and since each kind of work runs on
        one cluster at a time it is never used twice. At most once a minute each."""
        if PROVISION == "off" or (not force and time.time() - self.adopted.get(email, 0) < 60):
            return
        self.adopted[email] = time.time()
        changed = False
        for p in FED.peers():
            now = int(time.time())
            try:
                theirs = [r for r in FED.call(p, email, "work", timeout=10).get("requests") or []
                          if r.get("status") == "approved" and int(r.get("expires") or 0) > now
                          and not str(r.get("decided_by") or "").startswith("via ")]   # only what was approved there, not echoes of ours
            except Exception as e:
                print("could not ask %s for the approvals of %s: %s: %s" % (p["name"], email, type(e).__name__, e), flush=True)
                continue  # keep whatever copy we have; it runs out by itself
            want = (0.0, 0.0, 0, 0, 0)
            if theirs:
                want = (min(MAX_BOOST["cpu"], max(float(r.get("cpu") or 0) for r in theirs)),
                        min(MAX_BOOST["mem_gi"], max(float(r.get("mem_gi") or 0) for r in theirs)),
                        min(MAX_BOOST["gpu"], max(int(r.get("gpu") or 0) for r in theirs)),
                        max(int(r.get("expires") or 0) for r in theirs),
                        int(any(r.get("keep_running") for r in theirs)))
            via = "via " + p["name"]
            db = self._open()
            old = db.execute("SELECT cpu, mem_gi, gpu, expires, keep_running FROM requests WHERE email=? AND status='approved' AND decided_by=?", (email, via)).fetchone()
            have = (float(old["cpu"]), float(old["mem_gi"]), int(old["gpu"]), int(old["expires"]), int(old["keep_running"] or 0)) if old else (0.0, 0.0, 0, 0, 0)
            if have != want:
                with db:
                    db.execute("DELETE FROM requests WHERE email=? AND decided_by=?", (email, via))
                    if theirs:
                        db.execute("INSERT INTO requests(email, created, cpu, mem_gi, gpu, days, keep_running, urgent, reason, status, decided_by, decided, expires)"
                                   " VALUES(?,?,?,?,?,?,?,0,?,'approved',?,?,?)",
                                   (email, now, want[0], want[1], want[2], max(1, round((want[3] - now) / 86400)), want[4],
                                    "Approved on %s, valid here too" % p["name"], via, now, want[3]))
                changed = True
            db.close()
            if have != want:
                AUTH.log(email, "approval carried over" if theirs else "carried approval ended",
                         "%g cores, %g GiB, %d GPU, approved on %s" % (want[0], want[1], want[2], p["name"]))
        if changed:
            self.reconcile_one(email)

    def owners(self):
        db = self._open()
        out = {r["namespace"]: r["email"] for r in db.execute("SELECT namespace, email FROM accounts WHERE status='active'")}
        db.close()
        return out

    def mine(self, email):
        db = self._open()
        acc = db.execute("SELECT * FROM accounts WHERE email=?", (email,)).fetchone()
        reqs = [dict(r) for r in db.execute("SELECT * FROM requests WHERE email=? ORDER BY id DESC LIMIT 10", (email,))]
        ahead = db.execute("SELECT COUNT(*) FROM accounts WHERE status='waiting' AND created<?", (acc["created"],)).fetchone()[0] if acc else 0
        db.close()
        if not acc:
            return {"mode": PROVISION, "account": None, "requests": []}
        return {"mode": PROVISION, "kubeconfig": bool(PUBLIC_API), "gpu_unit_mib": GPU_MEM_MIB, "gpu_per_card": GPU_PER_CARD,
                "account": dict(acc, applied=None, ahead=ahead), "quota": self.quota_for(email),
                "minimum": MIN_QUOTA, "limits": MAX_BOOST, "requests": reqs, "admins": admin_list(),
                "idle": {"warn_days": IDLE_WARN_DAYS, "stop_days": IDLE_STOP_DAYS, "busy_hours": PRESSURE_IDLE_HOURS,
                         "busy_grace": PRESSURE_GRACE_MINUTES}}

    GRANT_EVENTS = ("asked for more", "quota set", "extra compute halved", "extra compute given back", "idle warning", "stopped idle workloads", "connected by SSH",
                    "started app", "stopped app", "restarted app", "deployed")

    def grants(self, email):
        """For an admin opening someone's profile: their recent approved requests (with when each ends) and the events
        around them, so it is plain whether extra compute is being used, sitting idle or about to run out."""
        db = self._open()
        try:
            reqs = [{k: r[k] for k in r.keys() if k in ("id", "created", "cpu", "mem_gi", "gpu", "days", "reason", "status", "decided_by",
                                                         "decided", "expires", "urgent", "halved", "halved_from", "given_back")}
                    for r in db.execute("SELECT * FROM requests WHERE email=? AND status IN ('approved','ended') ORDER BY decided DESC LIMIT 6", (email,))]
            since = min([r["decided"] or r["created"] for r in reqs] + [int(time.time()) - 14 * 86400])
            marks = ",".join("?" * len(self.GRANT_EVENTS))
            events = [dict(ts=r[0], action=r[1], detail=r[2]) for r in db.execute(
                "SELECT ts, action, detail FROM audit WHERE email=? AND ts>=? AND action IN (%s) ORDER BY ts DESC LIMIT 400" % marks,
                (email, since) + self.GRANT_EVENTS)]
        finally:
            db.close()
        return {"now": int(time.time()), "requests": reqs, "events": events, "quota": self.quota_for(email), "minimum": MIN_QUOTA,
                "gpu_unit_mib": GPU_MEM_MIB, "idle_hours": PRESSURE_IDLE_HOURS}

    def overview(self):
        db = self._open()
        out = {"mode": PROVISION,
               "requests": [dict(r) for r in db.execute("SELECT * FROM requests ORDER BY (status='pending') DESC, urgent DESC, id DESC LIMIT 100")],
               "accounts": [dict(r, applied=None) for r in db.execute("SELECT * FROM accounts ORDER BY created DESC LIMIT 500")]}
        db.close()
        return out

    def kubeconfig(self, email):
        """A week-long access file for the person's own namespace."""
        db = self._open()
        acc = db.execute("SELECT * FROM accounts WHERE email=? AND status='active'", (email,)).fetchone()
        db.close()
        if not acc or PROVISION != "live" or not PUBLIC_API:
            return None
        ns, sa = acc["namespace"], "u-" + acc["namespace"][2:]
        tok = kube_send("POST", "/api/v1/namespaces/%s/serviceaccounts/%s/token" % (ns, sa),
                        {"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest", "spec": {"expirationSeconds": 7 * 86400}})
        AUTH.log(email, "downloaded access file", ns)
        return ("apiVersion: v1\nkind: Config\ncurrent-context: {ns}\nclusters:\n- name: nst\n  cluster:\n    server: {api}\n"
                "contexts:\n- name: {ns}\n  context: {{cluster: nst, user: {sa}, namespace: {ns}}}\n"
                "users:\n- name: {sa}\n  user:\n    token: {token}\n").format(ns=ns, api=PUBLIC_API, sa=sa, token=tok["status"]["token"])


class Workspace:
    """What a student can do from the browser, inside their own namespace only."""

    NAME = re.compile(r"[a-z]([a-z0-9-]{0,38}[a-z0-9])?")
    IMAGE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/:@-]{0,250}")
    ENVKEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,60}")

    def __init__(self):
        self.tokens = {}  # email -> (token, good until)

    def spaces(self, email):
        """Namespaces from before the dashboard that an admin has handed to this person, besides their own."""
        db = AUTH._open()
        out = [r[0] for r in db.execute("SELECT namespace FROM spaces WHERE email=? ORDER BY added", (email,))]
        db.close()
        return out

    def _acc(self, email, space=None):
        if space:
            ns, tok = self._acc(email)
            if space == ns:
                return ns, tok
            if space not in self.spaces(email):
                raise PermissionError("That project is not yours.")
            return space, tok   # the same personal account; an admin gave it rights in that namespace
        db = PROV._open()
        acc = db.execute("SELECT * FROM accounts WHERE email=? AND status='active'", (email,)).fetchone()
        db.close()
        if not acc or PROVISION != "live" or not _in_cluster():
            raise PermissionError("Your namespace is not live yet.")
        tok, until = self.tokens.get(email, ("", 0))
        if until < time.time() + 120:
            ns = acc["namespace"]
            tok = kube_send("POST", "/api/v1/namespaces/%s/serviceaccounts/u-%s/token" % (ns, ns[2:]),
                            {"apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest",
                             "spec": {"expirationSeconds": 3600}})["status"]["token"]
            self.tokens[email] = (tok, time.time() + 3600)
        return acc["namespace"], tok

    @staticmethod
    def _explain(e):
        """Turn a refusal from the cluster into something a student can act on."""
        try:
            msg = json.loads(e.read()).get("message", "")
        except Exception:
            msg = ""
        if "exceeded quota" in msg:
            return "That would go over your quota. Use a smaller size, remove something, or ask for more."
        if "already exists" in msg:
            return "You already have something with that name."
        if "violates PodSecurity" in msg:
            return "The cluster does not allow that kind of container (privileged or host access)."
        if e.code == 404:
            return "That no longer exists."
        return "The cluster refused: %s" % (msg[:200] or e.code)

    @staticmethod
    def _why(pod):
        """Plain reason a pod is not running yet, or ''."""
        st = pod.get("status", {})
        for c in st.get("conditions", []):
            if c.get("type") == "PodScheduled" and c.get("status") == "False":
                if "Insufficient" in (c.get("message") or ""):
                    return "Waiting: the cluster is full right now. It starts automatically as soon as space frees up - nothing for you to do."
                return "Waiting for a machine it can run on."
        for cs in st.get("containerStatuses", []):
            w = (cs.get("state") or {}).get("waiting") or {}
            r = w.get("reason", "")
            if r in ("ImagePullBackOff", "ErrImagePull", "InvalidImageName"):
                return "The image could not be downloaded. Check its name, and that it is public."
            if r == "CrashLoopBackOff":
                return "It starts and then stops again. Open Logs to see why."
            if r in ("CreateContainerConfigError", "CreateContainerError"):
                return "It could not be started: %s" % (w.get("message", "")[:120] or r)
        return ""

    # CPU and GPU are separate allowances, each for one cluster at a time. Ordinary work on one cluster never stops
    # someone from using a GPU on the other.
    ELSEWHERE = {"cpu": ("You already have ordinary (CPU) work running on %s. Your CPU allowance is for one cluster at a time, so "
                         "that everyone gets a share: stop or remove it there first, or start this one there instead. "
                         "This does not affect GPU work."),
                 "gpu": ("You already have GPU work running on %s. Your GPU allowance is for one cluster at a time, so that "
                         "more people get a turn: stop or remove it there first, or start this one there instead.")}
    HOME_LABEL = "cluster-watch/home"   # on every pod that mounts the saved folder
    KIND_LABEL = "cluster-watch/kind"
    hosts = threading.Lock()            # one web address is claimed at a time

    @staticmethod
    def _pod_state(pod):
        return pod.get("status", {}).get("phase", "")

    def _ingresses(self, ns):
        """Web addresses in a namespace: {app name: host}. Read with the dashboard's own rights."""
        if not APP_DOMAIN:
            return {}
        try:
            items = kube_get("/apis/networking.k8s.io/v1/namespaces/%s/ingresses" % ns)["items"]
        except urllib.error.HTTPError:
            return {}
        return {i["metadata"]["name"]: r["host"] for i in items for r in (i["spec"].get("rules") or [])[:1] if r.get("host")}

    def list(self, email, space=None):
        ns, tok = self._acc(email, space)
        raw_pods = kube_as(tok, "GET", "/api/v1/namespaces/%s/pods" % ns)["items"]
        why, gpu_wait = {}, set()
        for p in raw_pods:
            app = (p["metadata"].get("labels") or {}).get("app", "")
            if app and self._why(p):
                why[app] = self._why(p)
            if app and self._queued(p):
                gpu_wait.add(app)
                why[app] = "Waiting for a GPU: all of them here are in use. It starts automatically when one frees up."
        urls = self._ingresses(ns)
        stamp = lambda t: calendar.timegm(time.strptime(t, "%Y-%m-%dT%H:%M:%SZ")) if t else 0
        out = []
        for d in kube_as(tok, "GET", "/apis/apps/v1/namespaces/%s/deployments" % ns)["items"]:
            c = d["spec"]["template"]["spec"]["containers"][0]
            fail = next((x.get("message", "") for x in d.get("status", {}).get("conditions", [])
                         if x.get("type") == "ReplicaFailure" and x.get("status") == "True"), "")
            name = d["metadata"]["name"]
            kind = "workspace" if (d["metadata"].get("labels") or {}).get(self.KIND_LABEL) == "workspace" else "app"
            ready, replicas = d.get("status", {}).get("readyReplicas", 0), d["spec"].get("replicas", 0)
            paused = "" if replicas else (d["metadata"].get("annotations") or {}).get(self.PAUSED, "")
            item = {"name": name, "kind": kind, "image": c["image"], "replicas": replicas,
                    "problem": paused or ("Does not fit in your quota." if "exceeded quota" in fail else (fail[:160] or why.get(name, ""))),
                    "waiting": why.get(name, "").startswith("Waiting"), "ready": ready,
                    "gpu": pod_gpus(d["spec"]["template"]["spec"]), "gpu_wait": name in gpu_wait, "paused": bool(paused),
                    "previous": bool((d["metadata"].get("annotations") or {}).get(self.PREVIOUS)),
                    "command": (c.get("command") or ["", "", ""])[2] if (c.get("command") or [])[:2] == ["sh", "-c"] else "",
                    "cpu": cpu_q((c.get("resources", {}).get("limits") or {}).get("cpu")),
                    "mem_mi": int(mem_q((c.get("resources", {}).get("limits") or {}).get("memory")) / 2**20),
                    "state": "running" if ready else "starting" if replicas else "stopped",
                    "port": (c.get("ports") or [{}])[0].get("containerPort"), "url": urls.get(name, ""),
                    "folder": any(m.get("name") == "home" for m in c.get("volumeMounts") or []),
                    "created": stamp(d["metadata"]["creationTimestamp"])}
            if kind == "workspace":
                try:
                    sec = kube_as(tok, "GET", "/api/v1/namespaces/%s/secrets/%s-password" % (ns, name))
                    item["password"] = base64.b64decode(sec["data"]["password"]).decode()
                    item["plugin"] = (d["metadata"].get("labels") or {}).get(PLUGIN_LABEL, "")
                except (urllib.error.HTTPError, KeyError, ValueError):
                    pass
            out.append(item)
        for j in kube_as(tok, "GET", "/apis/batch/v1/namespaces/%s/jobs" % ns)["items"]:
            c = j["spec"]["template"]["spec"]["containers"][0]
            name, st = j["metadata"]["name"], j.get("status", {})
            conds = {x["type"]: x for x in st.get("conditions", []) if x.get("status") == "True"}
            problem, paused = "", False
            if j["spec"].get("suspend"):
                state, paused = "stopped", True
                problem = (j["metadata"].get("annotations") or {}).get(self.PAUSED, "") or "Paused."
            elif "Failed" in conds:
                state = "failed"
                problem = ("Stopped: it reached its time limit of %g hours." % (j["spec"].get("activeDeadlineSeconds", 0) / 3600)
                           if conds["Failed"].get("reason") == "DeadlineExceeded" else "It ended with an error. Open Logs to see why.")
            elif "Complete" in conds or st.get("succeeded"):
                state = "finished"
            else:
                problem = why.get(name, "")
                state = "running" if st.get("ready") or any(
                    (p["metadata"].get("labels") or {}).get("app") == name and self._pod_state(p) == "Running" for p in raw_pods) else "starting"
            of = next((o["name"] for o in j["metadata"].get("ownerReferences") or [] if o.get("kind") == "CronJob"), "")
            out.append({"name": name, "kind": "shell" if (j["metadata"].get("labels") or {}).get(self.KIND_LABEL) == "shell" else "job",
                        "of": of, "image": c["image"], "replicas": 1, "problem": problem,
                        "waiting": problem.startswith("Waiting"), "ready": 1 if state == "running" else 0, "state": state,
                        "gpu": pod_gpus(j["spec"]["template"]["spec"]), "gpu_wait": name in gpu_wait and state == "starting", "paused": paused,
                        "port": None, "url": "", "folder": any(m.get("name") == "home" for m in c.get("volumeMounts") or []),
                        "created": stamp(j["metadata"]["creationTimestamp"]),
                        "ended": stamp(st.get("completionTime") or (conds.get("Failed") or {}).get("lastTransitionTime")),
                        "hours": j["spec"].get("activeDeadlineSeconds", 0) / 3600})
        for cj in kube_as(tok, "GET", "/apis/batch/v1/namespaces/%s/cronjobs" % ns)["items"]:
            t = cj["spec"]["jobTemplate"]["spec"]["template"]["spec"]
            c, off = t["containers"][0], bool(cj["spec"].get("suspend"))
            out.append({"name": cj["metadata"]["name"], "kind": "cron", "image": c["image"], "replicas": 1, "waiting": False, "ready": 0,
                        "problem": ((cj["metadata"].get("annotations") or {}).get(self.PAUSED, "") or "Stopped.") if off else "",
                        "state": "stopped" if off else "scheduled", "paused": off, "schedule": cj["spec"]["schedule"],
                        "last": stamp(cj.get("status", {}).get("lastScheduleTime")), "port": None, "url": "", "gpu": pod_gpus(t), "gpu_wait": False,
                        "folder": any(m.get("name") == "home" for m in c.get("volumeMounts") or []),
                        "created": stamp(cj["metadata"]["creationTimestamp"]),
                        "hours": cj["spec"]["jobTemplate"]["spec"].get("activeDeadlineSeconds", 0) / 3600})
        out.sort(key=lambda a: -a["created"])
        # newest first, so the pod the page picks for an app is its current one
        pods = [{"name": p["metadata"]["name"], "phase": self._pod_state(p), "ending": bool(p["metadata"].get("deletionTimestamp")),
                 "app": (p["metadata"].get("labels") or {}).get("app", "")}
                for p in sorted(raw_pods, key=lambda p: p["metadata"].get("creationTimestamp", ""), reverse=True)]
        folder = None
        try:
            pvc = kube_as(tok, "GET", "/api/v1/namespaces/%s/persistentvolumeclaims/home" % ns)
            folder = {"size": pvc["spec"]["resources"]["requests"]["storage"], "ready": pvc.get("status", {}).get("phase") == "Bound"}
        except urllib.error.HTTPError:
            pass
        res = {"namespace": ns, "apps": out, "pods": pods, "folder": folder, "folder_gi": FOLDER_GI,
               "gpu_unit_mib": GPU_MEM_MIB, "gpu_per_card": GPU_PER_CARD,
               "gpu": PROV.quota_for(email).get("gpu", 0), "gpu_free": COLLECTOR.gpu_free,
               "domain": APP_DOMAIN, "job_hours": JOB_HOURS}
        if space is None:  # then everything in the older namespaces handed to them
            res["spaces"] = self.spaces(email)
            for extra in res["spaces"]:
                try:
                    sub = self.list(email, extra)
                except (PermissionError, urllib.error.HTTPError) as e:
                    print("could not list %s for %s: %s" % (extra, email, e), flush=True)
                    continue
                res["apps"] += [dict(a, space=extra) for a in sub["apps"]]
                res["pods"] += [dict(p_, space=extra) for p_ in sub["pods"]]
        return res

    PATHS = {"job": "/apis/batch/v1/namespaces/%s/jobs/%s", "cron": "/apis/batch/v1/namespaces/%s/cronjobs/%s",
             "app": "/apis/apps/v1/namespaces/%s/deployments/%s"}
    PREVIOUS = "cluster-watch/previous"  # the container settings before the last edit, for "back to previous version"
    SCHEDULE = re.compile(r"[0-9*/,-]{1,30}( [0-9*/,-]{1,30}){4}")

    @staticmethod
    def _tmpl(kind, obj):
        return (obj["spec"]["jobTemplate"]["spec"] if kind == "cron" else obj["spec"])["template"]

    @staticmethod
    def _over(job):
        st = job.get("status", {})
        return bool(st.get("succeeded")) or any(x.get("status") == "True" and x["type"] in ("Complete", "Failed") for x in st.get("conditions", []))

    PAUSED = "cluster-watch/paused"     # why the dashboard paused something; shown on the page

    @staticmethod
    def _queued(pod):
        """A pod that wants a GPU and has not been given a machine yet."""
        return pod.get("status", {}).get("phase") == "Pending" and not pod["spec"].get("nodeName") and pod_gpus(pod["spec"]) > 0

    def gpu_state(self, email):
        """Where this person stands on this cluster, separately for ordinary (cpu) work and GPU work: whether anything
        of that kind has been given a machine (and since when), and what is still only waiting for one."""
        out = {"cpu": {"held": False, "since": 0}, "gpu": {"held": False, "since": 0}, "queued": []}
        stamp = lambda t: calendar.timegm(time.strptime(t, "%Y-%m-%dT%H:%M:%SZ"))
        def hold(kind, t):
            out[kind] = {"held": True, "since": min(out[kind]["since"] or t, t)}
        try:
            ns, tok = self._acc(email)
            for p in kube_as(tok, "GET", "/api/v1/namespaces/%s/pods" % ns)["items"]:
                if self._pod_state(p) not in ("Pending", "Running"):
                    continue
                if p["metadata"].get("deletionTimestamp"):
                    continue  # removed or stopped a moment ago and only shutting down: it no longer holds their turn
                if not p["spec"].get("nodeName"):
                    out["queued"].append((p["metadata"].get("labels") or {}).get("app", p["metadata"]["name"]))
                else:
                    hold("gpu" if pod_gpus(p["spec"]) else "cpu", stamp(p["metadata"]["creationTimestamp"]))
            for cj in kube_as(tok, "GET", "/apis/batch/v1/namespaces/%s/cronjobs" % ns)["items"]:
                if not cj["spec"].get("suspend"):  # a schedule that is switched on will run here
                    hold("gpu" if pod_gpus(cj["spec"]["jobTemplate"]["spec"]["template"]["spec"]) else "cpu", stamp(cj["metadata"]["creationTimestamp"]))
        except (PermissionError, urllib.error.HTTPError):
            pass
        out["queued"] = sorted(set(out["queued"]))
        return out

    def _find(self, email, name, space=None):
        """(namespace, token, 'job' or 'app', object) for one of this person's things, or an error string."""
        if not re.fullmatch(r"[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?", name):
            return "Unknown app."
        ns, tok = self._acc(email, space)
        for kind, path in self.PATHS.items():
            try:
                return ns, tok, kind, kube_as(tok, "GET", path % (ns, name))
            except urllib.error.HTTPError as e:
                if e.code != 404:
                    return self._explain(e)
        return "That no longer exists."

    def spec(self, email, name):
        """What it takes to start the same thing again somewhere else, in the form deploy() accepts."""
        got = self._find(email, name)
        if isinstance(got, str):
            return {"error": got}
        ns, tok, kind, obj = got
        if (obj["metadata"].get("labels") or {}).get(self.KIND_LABEL) == "workspace":
            return {"error": "A workspace cannot be moved."}
        if kind == "cron":
            return {"error": "A scheduled job cannot be moved."}
        c = obj["spec"]["template"]["spec"]["containers"][0]
        lim = c.get("resources", {}).get("limits") or {}
        cmd = c.get("command") or []
        pods = kube_as(tok, "GET", "/api/v1/namespaces/%s/pods?labelSelector=app%%3D%s" % (ns, name))["items"]
        return {"kind": kind, "name": name, "image": c["image"], "command": cmd[2] if len(cmd) == 3 and cmd[:2] == ["sh", "-c"] else "",
                "cpu": cpu_q(lim.get("cpu")), "mem_mi": int(mem_q(lim.get("memory")) / 2**20), "gpu": pod_gpus(obj["spec"]["template"]["spec"]),
                "port": (c.get("ports") or [{}])[0].get("containerPort") or 0,
                "hours": obj["spec"].get("activeDeadlineSeconds", 0) / 3600 if kind == "job" else 0,
                "folder": any(m.get("name") == "home" for m in c.get("volumeMounts") or []),
                "env": {e["name"]: e.get("value", "") for e in c.get("env") or [] if "valueFrom" not in e},
                "waiting": any(self._queued(p) for p in pods)}

    def give_way(self, email, winner, kind="gpu"):
        """This person's work of this kind (cpu or gpu) started on another cluster first: pause what they have of the
        same kind here, so one allowance is not used twice. Nothing is deleted; Start brings it back. Returns the names paused."""
        try:
            ns, tok = self._acc(email)
        except PermissionError:
            return []
        word = "GPU work" if kind == "gpu" else "ordinary (CPU) work"
        note = "Paused: your %s on %s started first, and that allowance is for one cluster at a time. Press Start when that one is finished." % (word, winner)
        mine = lambda spec: bool(pod_gpus(spec)) == (kind == "gpu")
        merge, done = "application/merge-patch+json", []
        try:
            for j in kube_as(tok, "GET", "/apis/batch/v1/namespaces/%s/jobs" % ns)["items"]:
                if mine(j["spec"]["template"]["spec"]) and not j["spec"].get("suspend") and not self._over(j) and not j["metadata"].get("ownerReferences"):
                    kube_as(tok, "PATCH", "/apis/batch/v1/namespaces/%s/jobs/%s" % (ns, j["metadata"]["name"]),
                            {"metadata": {"annotations": {self.PAUSED: note}}, "spec": {"suspend": True}}, merge)
                    done.append(j["metadata"]["name"])
            for cj in kube_as(tok, "GET", "/apis/batch/v1/namespaces/%s/cronjobs" % ns)["items"]:
                if mine(cj["spec"]["jobTemplate"]["spec"]["template"]["spec"]) and not cj["spec"].get("suspend"):
                    kube_as(tok, "PATCH", "/apis/batch/v1/namespaces/%s/cronjobs/%s" % (ns, cj["metadata"]["name"]),
                            {"metadata": {"annotations": {self.PAUSED: note}}, "spec": {"suspend": True}}, merge)
                    done.append(cj["metadata"]["name"])
            for d in kube_as(tok, "GET", "/apis/apps/v1/namespaces/%s/deployments" % ns)["items"]:
                if mine(d["spec"]["template"]["spec"]) and d["spec"].get("replicas", 0) > 0:
                    kube_as(tok, "PATCH", "/apis/apps/v1/namespaces/%s/deployments/%s" % (ns, d["metadata"]["name"]),
                            {"metadata": {"annotations": {self.PAUSED: note}}, "spec": {"replicas": 0}}, merge)
                    done.append(d["metadata"]["name"])
        except urllib.error.HTTPError as e:
            print("could not pause the work of %s: %s %s" % (email, e.code, e.read()[:200]), flush=True)
        if done:
            AUTH.log(email, "work paused", "%s · %s · %s on %s came first" % (ns, ", ".join(done), word, winner))
            notify(email, "Your %s on %s was paused" % (word, CLUSTER_NAME),
                   "Your %s on %s started first, so what you had of the same kind on %s (%s) has been paused: that allowance is for one "
                   "cluster at a time.\n\nNothing was deleted. When the other is finished or stopped, press Start on %s."
                   % (word, winner, CLUSTER_NAME, ", ".join(done), PUBLIC_URL or CLUSTER_NAME))
        return done

    def overview(self, email):
        """Everything the page needs about one person on this cluster, whether or not they have a namespace yet."""
        out = {"cluster_id": CLUSTER_ID, "cluster_name": CLUSTER_NAME, "provision": PROVISION, "folder_gi": FOLDER_GI,
               "domain": APP_DOMAIN, "job_hours": JOB_HOURS, "gpu": 0, "gpu_free": COLLECTOR.gpu_free, "account": None,
               "gpu_unit_mib": GPU_MEM_MIB, "gpu_per_card": GPU_PER_CARD,
               "namespace": "", "apps": [], "pods": [], "folder": None, "plugins": PLUGINS_PUBLIC, "home": HOME_NAME}
        if PROV.mine(email).get("account"):
            PROV.adopt(email)
        mine = PROV.mine(email)
        if mine.get("account"):
            out.update(account=mine["account"]["status"], stopped=mine["account"]["stopped"], quota=mine["quota"],
                       gpu=mine["quota"].get("gpu", 0), requests=mine["requests"][:5])
        try:
            out.update(self.list(email))
            out["ssh"] = SSH.info(email, out["namespace"])
        except PermissionError:
            pass
        if not out.get("account") and PROVISION == "live":  # not here yet: an approval from the other cluster still counts here
            try:
                out["gpu"] = max([min(MAX_BOOST["gpu"], int(FED.call(p, email, "allowance", timeout=6).get("gpu") or 0)) for p in FED.peers()] or [0])
            except Exception:
                pass
        return out

    def _host_free(self, host):
        """Nobody else in the whole cluster may already answer on this address."""
        items = kube_get("/apis/networking.k8s.io/v1/ingresses")["items"]
        return not any((r.get("host") or "").lower() == host for i in items for r in i["spec"].get("rules") or [])

    def deploy(self, email, body):
        home = body.get("kind") == "home"   # their home base: always the same small container, whatever else was sent
        if home:
            body = {"kind": "app", "name": HOME_NAME, "image": HOME_IMAGE, "command": HOME_CMD, "folder": True,
                    "cpu": 0.5, "mem_mi": 1024, "env": {"PATH": HOME_PATH}}
        gbox = body.get("kind") == "gpubase"   # their GPU container, sized from what they were approved and have free
        if gbox:
            size = self._gpu_box(email)
            if isinstance(size, str):
                return size
            body = dict(size, kind="app", name=GPU_NAME, image=GPU_HOME_IMAGE, command=GPU_CMD, folder=True, env={})
        tpl = None   # a start plugin: a workspace that opens that plugin's web page instead of VS Code
        if str(body.get("kind", "")).startswith("plugin:"):
            tpl = PLUGINS.get(str(body["kind"])[7:])
            if not tpl or tpl["type"] != "start":
                return "That option is not available on this cluster."
            body = dict(body, kind="workspace")
        kind = body.get("kind") if body.get("kind") in ("job", "workspace", "cron", "shell") else "app"
        name, image = str(body.get("name", "")).strip().lower(), str(body.get("image", "")).strip()
        command, folder = str(body.get("command", "")).strip(), bool(body.get("folder"))
        shell, schedule = kind == "shell", " ".join(str(body.get("schedule", "")).split())
        if shell:  # a small container with kubectl, signed in as this person, that closes itself after two hours
            kind, image, command, folder = "job", SHELL_IMAGE, "sleep infinity", False
            body = dict(body, cpu=0.25, mem_mi=256, hours=2, gpu=0, env={}, port=0, url="")
        if kind == "cron" and not self.SCHEDULE.fullmatch(schedule):
            return "The schedule needs five parts: minute, hour, day of month, month, day of week. For example 0 2 * * * is every night at 2:00."
        if not self.NAME.fullmatch(name):
            return "Name: lowercase letters, digits and dashes, starting with a letter (at most 40)."
        if kind == "workspace":
            image, command, folder = WORKSPACE_IMAGE, "", True
            if tpl:
                wants_gpu = tpl["gpu"] and str(body.get("gpu") or "0").strip() not in ("0", "0.0", "")
                image = tpl["gpu_image"] if wants_gpu and tpl["gpu_image"] else tpl["image"]
            body = dict(body, port=tpl["port"] if tpl else 8080, cpu=body.get("cpu") or 1, mem_mi=body.get("mem_mi") or 2048, env={},
                        gpu=body.get("gpu") if tpl and tpl["gpu"] else 0)
        if not self.IMAGE.fullmatch(image):
            return "That does not look like a container image name."
        try:
            cpu = min(16.0, max(0.05, float(body.get("cpu") or 0.25)))
            mem = min(65536, max(32, int(body.get("mem_mi") or 256)))
            port = int(body.get("port") or 0)
            hours = min(JOB_HOURS[1], max(0.1, float(body.get("hours") or JOB_HOURS[0])))
            gpu = min(8, max(0, int(body.get("gpu") or 0)))
        except (TypeError, ValueError):
            return "CPU, memory, port and hours must be numbers."
        if not 0 <= port <= 65535:
            return "Port must be between 1 and 65535, or empty."
        if kind in ("job", "cron"):
            port = 0
        url, host = str(body.get("url", "")).strip().lower(), ""
        if kind == "workspace" and not url:
            return "Choose a web address for the workspace."
        if url:
            if not APP_DOMAIN:
                return "Web addresses are not switched on yet."
            if not port:
                return "To get a web address, give the port your app listens on."
            if not re.fullmatch(r"[a-z][a-z0-9-]{1,38}[a-z0-9]", url) or "--" in url:
                return "Web address: 3 to 40 lowercase letters, digits and dashes, starting with a letter."
            if url in RESERVED_HOSTS:
                return "That web address is reserved. Choose another."
            host = "%s.%s" % (url, APP_DOMAIN)
        env = []
        for k, v in list((body.get("env") or {}).items())[:30]:
            if not self.ENVKEY.fullmatch(str(k)):
                return "Setting names use letters, digits and underscores."
            env.append({"name": str(k), "value": str(v)[:2000]})
        ns, tok = self._acc(email)
        base = "/api/v1/namespaces/%s" % ns
        other = FED.gpu_elsewhere(email, "gpu" if gpu else "cpu")
        if other:
            return self.ELSEWHERE["gpu" if gpu else "cpu"] % other
        PROV.adopt(email, force=True)   # what was approved on the other cluster counts here, as of this moment
        # A deployment that cannot fit is accepted by the cluster and then never starts, so check first.
        try:
            st = kube_as(tok, "GET", base + "/resourcequotas/student-quota").get("status") or {}
            hard, used = st.get("hard") or {}, st.get("used") or {}
            for key, want, conv, what in (("limits.cpu", cpu, cpu_q, "cores"), ("limits.memory", mem * 2**20, mem_q, "memory")):
                if key in hard and conv(used.get(key)) + want > conv(hard[key]) + 1e-9:
                    left = max(0, conv(hard[key]) - conv(used.get(key)))
                    cap = conv(hard[key])
                    show = (lambda v: "%g cores" % round(v, 2)) if what == "cores" else (lambda v: "%d MiB" % (v / 2**20))
                    if want > cap + 1e-9:  # bigger than their whole allowance: nothing they remove would make it fit
                        return ("You asked for %s, but the most you can use at once is %s. Choose %s or less, or use "
                                "Ask for more compute to have your limit raised." % (show(want), show(cap), show(cap)))
                    return ("You asked for %s, but only %s of your %s is free right now; the rest is used by your other work. "
                            "Choose %s or less, stop or remove something, or ask for more compute." % (show(want), show(left), show(cap), show(left)))
            # GPU allowance, counted in the units people ask for: whole GPUs, or shares of one card's memory
            gkey, unit = ("requests.nvidia.com/gpumem", GPU_MEM_MIB) if GPU_MEM_MIB and "requests.nvidia.com/gpumem" in hard else ("requests.nvidia.com/gpu", 1)
            num = lambda v: int(float(mem_q(v) if not str(v or 0).replace(".", "").isdigit() else (v or 0)))
            if gpu and gkey in hard:
                have, busy = num(hard[gkey]) // unit, -(-num(used.get(gkey)) // unit)
                what = "%d GB of GPU memory" % (GPU_MEM_MIB // 1000) if GPU_MEM_MIB else "GPU"
                if have == 0:
                    return "You have no GPU allowance on %s yet. Ask for one below." % CLUSTER_NAME
                if GPU_MEM_MIB and gpu > GPU_PER_CARD:
                    return "One GPU card here has %d GB, so the most one job can have is %d shares (a whole card)." % (GPU_CARD_MIB // 1000, GPU_PER_CARD)
                if busy + gpu > have:
                    return "That is more GPU than you have left on %s: your allowance is %d x %s and %d %s in use. Stop or remove the other GPU work first, or ask for more." % (
                        CLUSTER_NAME, have, what, busy, "is" if busy == 1 else "are")
            if "pods" in hard and int(used.get("pods", 0)) + 1 > int(hard["pods"]):
                return "You are at your limit of %s pods. Remove something first." % hard["pods"]
        except urllib.error.HTTPError:
            pass  # no quota to read: let the cluster decide
        for other in self.PATHS.values():
            try:
                kube_as(tok, "GET", other % (ns, name))
                return "You already have something with that name."
            except urllib.error.HTTPError as e:
                if e.code != 404:
                    return self._explain(e)
        ctr = {"name": "app", "image": image, "env": env,
               "resources": {"requests": {"cpu": "%dm" % (cpu * 500), "memory": "%dMi" % (mem // 2)},
                             "limits": {"cpu": "%dm" % (cpu * 1000), "memory": "%dMi" % mem}},
               }
        if gpu:  # whole GPUs; the quota (zero unless an admin approved a request) decides whether it is allowed
            if GPU_MEM_MIB:
                # One card, with as much of its memory as they asked for. Asking the cluster for two "GPUs" would mean
                # two cards in one machine, which no machine here has, so that would wait for ever.
                if gpu > GPU_PER_CARD:
                    return "One GPU card here has %d GB. Ask for at most %d (a whole card)." % (GPU_CARD_MIB // 1000, GPU_PER_CARD)
                ctr["resources"]["limits"]["nvidia.com/gpu"] = "1"
                ctr["resources"]["limits"]["nvidia.com/gpumem"] = str(gpu * GPU_MEM_MIB)
            else:
                ctr["resources"]["limits"]["nvidia.com/gpu"] = str(gpu)
        if command:
            ctr["command"] = ["sh", "-c", command[:2000]]
        if port:
            ctr["ports"] = [{"containerPort": port}]
        labels = {"app": name}
        pod = {"containers": [ctr]}
        if gpu:
            pod["tolerations"] = GPU_TOLERATIONS
        if home:
            pod["serviceAccountName"] = "u-" + ns[2:]   # kubectl inside it is them: it sees and changes only their namespace
            pod["hostname"] = HOME_NAME                   # the same machine name after every restart
        if gbox:
            pod["hostname"] = GPU_NAME
            ctr["imagePullPolicy"] = "IfNotPresent"       # several GB: never fetched again once a machine has it
            ctr["securityContext"] = {"runAsUser": 0}
        if shell:
            labels[self.KIND_LABEL] = "shell"
            pod["serviceAccountName"] = "u-" + ns[2:]   # their own limited account: kubectl sees and changes only their namespace
        if kind == "workspace":
            labels[self.KIND_LABEL] = "workspace"
            ctr["command"] = ["/usr/bin/entrypoint.sh", "--bind-addr", "0.0.0.0:8080", "--disable-telemetry",
                              "--user-data-dir", "/data/.code-server", "--extensions-dir", "/data/.code-server/extensions", "/data"]
            ctr["env"] = [{"name": "PASSWORD", "valueFrom": {"secretKeyRef": {"name": name + "-password", "key": "password"}}}]
            if tpl:   # the plugin's own program; the password shown on the dashboard reaches it in the variable it names
                labels[PLUGIN_LABEL] = tpl["id"]
                ctr.pop("command", None)
                if tpl["command"]:
                    ctr["command"] = list(tpl["command"])
                ctr["env"] = ([{"name": tpl["password_env"], "valueFrom": {"secretKeyRef": {"name": name + "-password", "key": "password"}}}]
                              if tpl["password_env"] else []) + [{"name": k, "value": v} for k, v in tpl["env"].items()]
        if folder:
            # One folder per person, kept until they remove it. Everything that mounts it runs on the
            # same machine, because the volume can only be attached to one machine at a time.
            labels[self.HOME_LABEL] = "1"
            ctr["volumeMounts"] = [{"name": "home", "mountPath": "/data"}]
            pod.update(volumes=[{"name": "home", "persistentVolumeClaim": {"claimName": "home"}}],
                       securityContext={"fsGroup": 1000, "fsGroupChangePolicy": "OnRootMismatch"},
                       affinity={"podAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{
                           "labelSelector": {"matchLabels": {self.HOME_LABEL: "1"}}, "topologyKey": "kubernetes.io/hostname"}]}})
        if home and folder:
            # The saved folder stays on the machine that first holds it, and GPU work must be next to it. So a home base
            # goes to a machine with a GPU when one has room; that way `ssh gpu.<cluster>` finds the folder beside it.
            gn = sorted(gpu_nodes())
            if gn:
                pod["affinity"]["nodeAffinity"] = {"preferredDuringSchedulingIgnoredDuringExecution": [{"weight": 50, "preference": {
                    "matchExpressions": [{"key": "kubernetes.io/hostname", "operator": "In", "values": gn}]}}]}
        meta = {"name": name, "labels": labels}
        tmpl = {"metadata": {"labels": labels}, "spec": pod}
        try:
            with self.hosts:
                if host and not self._host_free(host):
                    return "The web address %s is already taken. Choose another." % host
                if folder:
                    try:
                        kube_as(tok, "GET", base + "/persistentvolumeclaims/home")
                    except urllib.error.HTTPError as e:
                        if e.code != 404:
                            raise
                        size = PROV.folder_gi(email)
                        spec = {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "%dGi" % size}}}
                        if STORAGE_CLASS:
                            spec["storageClassName"] = STORAGE_CLASS
                        kube_as(tok, "POST", base + "/persistentvolumeclaims", {
                            "apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": {"name": "home"}, "spec": spec})
                        AUTH.log(email, "created saved folder", "%s · %d GiB" % (ns, size))
                if kind == "workspace":
                    kube_as(tok, "POST", base + "/secrets", {
                        "apiVersion": "v1", "kind": "Secret", "metadata": {"name": name + "-password", "labels": {"app": name}},
                        "stringData": {"password": secrets.token_urlsafe(18)}})
                if kind in ("job", "cron"):
                    pod["restartPolicy"] = "Never"
                    jobspec = {"backoffLimit": 0, "activeDeadlineSeconds": int(hours * 3600),
                               "ttlSecondsAfterFinished": 7 * 86400, "template": tmpl}
                    if kind == "cron":  # runs never overlap; the last three of each outcome are kept to look at
                        kube_as(tok, "POST", "/apis/batch/v1/namespaces/%s/cronjobs" % ns, {
                            "apiVersion": "batch/v1", "kind": "CronJob", "metadata": meta,
                            "spec": {"schedule": schedule, "timeZone": CRON_TZ, "concurrencyPolicy": "Forbid",
                                     "successfulJobsHistoryLimit": 3, "failedJobsHistoryLimit": 3, "jobTemplate": {"spec": jobspec}}})
                    else:
                        kube_as(tok, "POST", "/apis/batch/v1/namespaces/%s/jobs" % ns, {
                            "apiVersion": "batch/v1", "kind": "Job", "metadata": meta, "spec": jobspec})
                else:
                    spec = {"replicas": 1, "selector": {"matchLabels": {"app": name}}, "template": tmpl}
                    if folder:
                        spec["strategy"] = {"type": "Recreate"}
                    kube_as(tok, "POST", "/apis/apps/v1/namespaces/%s/deployments" % ns, {
                        "apiVersion": "apps/v1", "kind": "Deployment", "metadata": meta, "spec": spec})
                if port:
                    kube_as(tok, "POST", base + "/services", {
                        "apiVersion": "v1", "kind": "Service", "metadata": {"name": name, "labels": {"app": name}},
                        "spec": {"selector": {"app": name}, "ports": [{"port": port, "targetPort": port}]}})
                if host:
                    # Students cannot create web addresses themselves; the dashboard does it after the checks above.
                    try:
                        kube_send("POST", "/apis/networking.k8s.io/v1/namespaces/%s/ingresses" % ns, {
                            "apiVersion": "networking.k8s.io/v1", "kind": "Ingress",
                            "metadata": {"name": name, "labels": {"app": name, MANAGED_LABEL: "cluster-watch"}},
                            "spec": {"ingressClassName": INGRESS_CLASS, "rules": [{"host": host, "http": {"paths": [{
                                "path": "/", "pathType": "Prefix",
                                "backend": {"service": {"name": name, "port": {"number": port}}}}]}}]}})
                    except urllib.error.HTTPError as e:
                        print("web address %s failed: %s %s" % (host, e.code, e.read()[:300]), flush=True)
                        AUTH.log(email, "started " + kind, "%s/%s · %s · web address failed" % (ns, name, image[:80]))
                        return "It started, but the web address could not be set up. Tell an admin."
        except urllib.error.HTTPError as e:
            return self._explain(e)
        AUTH.log(email, "started " + kind, "%s/%s · %s · %g cores, %d MiB%s%s%s" % (
            ns, name, image[:80], cpu, mem, (" · %d GPU" % gpu if gpu else "") + (" · %g h limit" % hours if kind in ("job", "cron") else "") + (" · " + schedule if kind == "cron" else ""),
            " · saved folder" if folder else "", " · https://" + host if host else ""))
        return None

    def _gpu_box(self, email):
        """Size of this person's GPU container: {"cpu", "mem_mi", "gpu"}, or the reason they cannot have one now."""
        PROV.adopt(email, force=True)   # what the other cluster's admins approved counts here
        units = int(PROV.quota_for(email).get("gpu") or 0)
        if not units:
            return ("You have no GPU approved on %s right now. Ask for one on the dashboard (Ask for more compute); "
                    "this works as soon as an admin approves it." % CLUSTER_NAME)
        ns, tok = self._acc(email)
        cpu, mem = 2.0, 6144
        try:
            st = kube_as(tok, "GET", "/api/v1/namespaces/%s/resourcequotas/student-quota" % ns).get("status") or {}
            hard, used = st.get("hard") or {}, st.get("used") or {}
            cpu = min(8.0, cpu_q(hard["limits.cpu"]) - cpu_q(used.get("limits.cpu")))
            mem = min(32768, int((mem_q(hard["limits.memory"]) - mem_q(used.get("limits.memory"))) / 2**20))
        except (urllib.error.HTTPError, KeyError):
            pass
        cpu = int(cpu * 4) / 4
        if cpu < 1 or mem < 2048:
            return ("A GPU container needs at least 1 core and 2 GiB, and your other work is using most of your allowance. "
                    "Stop something on the dashboard first, or ask an admin for more.")
        gn = gpu_nodes()
        try:
            away = sorted({(p["metadata"].get("labels") or {}).get("app", "?") for p in kube_as(tok, "GET", "/api/v1/namespaces/%s/pods" % ns)["items"]
                           if (p["metadata"].get("labels") or {}).get(self.HOME_LABEL) == "1" and not p["metadata"].get("deletionTimestamp")
                           and p["spec"].get("nodeName") and p["spec"]["nodeName"] not in gn and self._pod_state(p) in ("Pending", "Running")})
        except urllib.error.HTTPError:
            away = []
        if gn and away:
            return ("Your saved folder is in use by %s on a machine without a GPU, and the folder can only be on one machine at a time. "
                    "Stop %s on the dashboard, then run this again." % (", ".join(away), "it" if len(away) == 1 else "them"))
        return {"cpu": cpu, "mem_mi": mem, "gpu": min(units, GPU_PER_CARD)}

    def gpu_ended(self, email):
        """Their GPU approval ran out: the GPU container is stopped (its files stay in the saved folder)."""
        try:
            if not self.act(email, GPU_NAME, "stop"):
                AUTH.log(email, "GPU container stopped", "the approval ran out")
        except Exception as e:
            print("stopping %s's GPU container failed: %s: %s" % (email, type(e).__name__, e), flush=True)

    def act(self, email, name, action, space=None):
        if action not in ("delete", "restart", "stop", "retry", "rollback"):
            return "Unknown action."
        if not re.fullmatch(r"[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?", name):
            return "Unknown app."
        ns, tok = self._acc(email, space)
        merge = "application/merge-patch+json"
        try:
            if action == "delete":
                gone = 0
                for path in [p % (ns, name) for p in self.PATHS.values()] + [
                        "/api/v1/namespaces/%s/services/%s" % (ns, name), "/api/v1/namespaces/%s/secrets/%s-password" % (ns, name)]:
                    try:  # Background: a job's finished pods go with it
                        kube_as(tok, "DELETE", path, {"propagationPolicy": "Background"})
                        gone += 1
                    except urllib.error.HTTPError as e:
                        if e.code != 404:
                            raise
                if name in self._ingresses(ns):
                    kube_send("DELETE", "/apis/networking.k8s.io/v1/namespaces/%s/ingresses/%s" % (ns, name))
                if not gone:
                    return "That no longer exists."
                AUTH.log(email, "removed app", "%s/%s" % (ns, name))
                return None
            got = self._find(email, name, space)
            if isinstance(got, str):
                return got
            kind, obj = got[2], got[3]
            path, tmpl = self.PATHS[kind] % (ns, name), self._tmpl(kind, obj)
            idle = not obj["spec"].get("replicas", 0) if kind == "app" else bool(obj["spec"].get("suspend"))
            note = lambda text: {"metadata": {"annotations": {self.PAUSED: text}}}
            if action == "stop":
                if kind == "job" and self._over(obj):
                    return "It has already ended."
                if idle:
                    return "It is already stopped."
                kube_as(tok, "PATCH", path, dict(note("Stopped by you. Press Start to run it again."),
                                                 spec={"replicas": 0} if kind == "app" else {"suspend": True}), merge)
            elif action == "restart":
                if kind == "job" and not idle:
                    return "A job runs once. Press Run again to run it another time."
                if idle:
                    kind_ = "gpu" if pod_gpus(tmpl["spec"]) else "cpu"
                    other = FED.gpu_elsewhere(email, kind_)
                    if other:
                        return self.ELSEWHERE[kind_] % other
                if idle:
                    kube_as(tok, "PATCH", path, dict(note(None), spec={"replicas": 1} if kind == "app" else {"suspend": False}), merge)
                elif kind == "app":
                    c0 = tmpl["spec"]["containers"][0]
                    spec = {"metadata": {"annotations": {"cluster-watch/restarted": str(int(time.time()))}}}
                    if "allowPrivilegeEscalation" in (c0.get("securityContext") or {}):  # started before sudo was allowed
                        spec["spec"] = {"containers": [dict(self._sudo_ok(c0), securityContext=self._sudo_ok(c0).get("securityContext"))]}
                    kube_as(tok, "PATCH", path, {"spec": {"template": spec}}, merge)
                else:
                    return "It is already switched on."
            elif action == "retry":
                if kind != "job":
                    return "Only a job can be run again."
                if any(o.get("kind") == "CronJob" for o in obj["metadata"].get("ownerReferences") or []):
                    return "That run was started by a schedule; it runs again at its next time."
                if not self._over(obj) and not idle:
                    return "It is still running."
                if True:
                    kind_ = "gpu" if pod_gpus(tmpl["spec"]) else "cpu"
                    other = FED.gpu_elsewhere(email, kind_)
                    if other:
                        return self.ELSEWHERE[kind_] % other
                auto = lambda d: {k: v for k, v in (d or {}).items() if "controller-uid" not in k and "job-name" not in k}
                fresh = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "labels": auto(obj["metadata"].get("labels"))},
                         "spec": {"backoffLimit": 0, "activeDeadlineSeconds": obj["spec"].get("activeDeadlineSeconds", JOB_HOURS[0] * 3600),
                                  "ttlSecondsAfterFinished": 7 * 86400,
                                  "template": {"metadata": {"labels": auto(tmpl["metadata"].get("labels"))}, "spec": tmpl["spec"]}}}
                kube_as(tok, "DELETE", path, {"propagationPolicy": "Background"})
                for _ in range(30):  # the old one has to be gone before its name can be used again
                    try:
                        kube_as(tok, "GET", path)
                        time.sleep(0.5)
                    except urllib.error.HTTPError:
                        break
                kube_as(tok, "POST", "/apis/batch/v1/namespaces/%s/jobs" % ns, fresh)
            else:  # rollback
                prev = (obj["metadata"].get("annotations") or {}).get(self.PREVIOUS) if kind == "app" else None
                if not prev:
                    return "There is no earlier version to go back to."
                self._swap(tok, path, obj, json.loads(prev))
        except urllib.error.HTTPError as e:
            return self._explain(e)
        AUTH.log(email, {"stop": "stopped app", "restart": "restarted app", "retry": "ran job again", "rollback": "went back to previous version"}[action],
                 "%s/%s" % (ns, name))
        return None

    KEEP = ("image", "command", "resources", "env")

    @staticmethod
    def _sudo_ok(ctr):
        """The same container without the old "no new privileges" flag, so sudo and su work in it after its next start."""
        sc = {k: v for k, v in (ctr.get("securityContext") or {}).items() if k != "allowPrivilegeEscalation"}
        out = {k: v for k, v in ctr.items() if k != "securityContext"}
        if sc:
            out["securityContext"] = sc
        return out

    def _swap(self, tok, path, obj, new):
        """Put new settings on an app's container and remember the current ones, so one step back is always possible."""
        c = obj["spec"]["template"]["spec"]["containers"][0]
        old = {k: c[k] for k in self.KEEP if k in c}
        c2 = self._sudo_ok(dict({k: v for k, v in c.items() if k not in self.KEEP}, **new))
        spec = {"containers": [c2]}
        if "nvidia.com/gpu" in ((c2.get("resources") or {}).get("limits") or {}):
            spec["tolerations"] = GPU_TOLERATIONS   # now asking for a GPU: it may go to a machine kept for GPU work
        kube_as(tok, "PATCH", path, {"metadata": {"annotations": {self.PREVIOUS: json.dumps(old, separators=(",", ":"))}},
                                     "spec": {"template": {"spec": spec}}}, "application/merge-patch+json")

    def edit(self, email, body):
        """Change the image, command or size of a running app in place; the earlier settings are kept for one step back."""
        name = str(body.get("name", "")).strip().lower()
        got = self._find(email, name, str(body.get("space") or "") or None)
        if isinstance(got, str):
            return got
        ns, tok, kind, obj = got
        if kind != "app" or (obj["metadata"].get("labels") or {}).get(self.KIND_LABEL) == "workspace":
            return "Only an app can be edited. For a job, start a new one."
        c = obj["spec"]["template"]["spec"]["containers"][0]
        new = {k: c[k] for k in self.KEEP if k in c}
        image, command = str(body.get("image", "")).strip(), body.get("command")
        if image:
            if not self.IMAGE.fullmatch(image):
                return "That does not look like a container image name."
            new["image"] = image
        if command is not None:
            command = str(command).strip()
            new.pop("command", None)
            if command:
                new["command"] = ["sh", "-c", command[:2000]]
        try:
            lim = dict(new.get("resources", {}).get("limits") or {})
            req = dict(new.get("resources", {}).get("requests") or {})
            if body.get("cpu"):
                cpu = min(16.0, max(0.05, float(body["cpu"])))
                lim["cpu"], req["cpu"] = "%dm" % (cpu * 1000), "%dm" % (cpu * 500)
            if body.get("mem_mi"):
                mem = min(65536, max(32, int(body["mem_mi"])))
                lim["memory"], req["memory"] = "%dMi" % mem, "%dMi" % (mem // 2)
            new["resources"] = {"requests": req, "limits": lim}
        except (TypeError, ValueError):
            return "CPU and memory must be numbers."
        if new == {k: c[k] for k in self.KEEP if k in c}:
            return "Nothing was changed."
        try:
            self._swap(tok, self.PATHS["app"] % (ns, name), obj, new)
        except urllib.error.HTTPError as e:
            return self._explain(e)
        AUTH.log(email, "edited app", "%s/%s · %s" % (ns, name, new["image"][:80]))
        return None

    def events(self, email, name, space=None):
        """What the cluster did with one of this person's things lately, newest first, in its own words."""
        if not re.fullmatch(r"[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?", name):
            return {"error": "Unknown app."}
        ns, tok = self._acc(email, space)
        try:
            items = kube_as(tok, "GET", "/api/v1/namespaces/%s/events?limit=500" % ns)["items"]
        except urllib.error.HTTPError as e:
            return {"error": self._explain(e)}
        out = []
        for ev in items:
            obj = (ev.get("involvedObject") or {}).get("name", "")
            if obj == name or obj.startswith(name + "-"):
                when = ev.get("lastTimestamp") or ev.get("eventTime") or ev["metadata"].get("creationTimestamp") or ""
                out.append({"when": when[:19] + "Z" if when else "", "kind": (ev.get("involvedObject") or {}).get("kind", ""), "on": obj,
                            "reason": ev.get("reason", ""), "text": (ev.get("message") or "")[:300], "bad": ev.get("type") == "Warning",
                            "count": ev.get("count") or 1})
        out.sort(key=lambda e: e["when"], reverse=True)
        return {"events": out[:60]}

    # -- work from before the dashboard that has no owner on record: a person asks, an admin decides

    def claim(self, email, body):
        ns, reason = str(body.get("namespace", "")).strip().lower(), str(body.get("reason", "")).strip()[:400]
        if email in ADMIN_EMAILS:
            return "Admins already see every project."
        self._acc(email)  # they need their own namespace first: its account is what gets the access
        if len(reason) < 5:
            return "Say in a few words why it is yours."
        b = next((b for b in COLLECTOR.adm_obj.get("buckets", []) if ns in b.get("namespaces", [])), None)
        db = PROV._open()
        made = db.execute("SELECT 1 FROM accounts WHERE namespace=?", (ns,)).fetchone()
        db.close()
        if not b or b.get("kind") == "platform" or made:
            return "There is no project namespace called that. Check the exact name (as shown in Rancher or kubectl)."
        db = AUTH._open()
        try:
            if db.execute("SELECT 1 FROM spaces WHERE email=? AND namespace=?", (email, ns)).fetchone():
                return "That one is already yours."
            if db.execute("SELECT 1 FROM claims WHERE email=? AND namespace=? AND status='pending'", (email, ns)).fetchone():
                return "You have already asked for that one. An admin will answer."
            with db:
                cid = db.execute("INSERT INTO claims(email, namespace, reason, status, created) VALUES(?,?,?,'pending',?)", (email, ns, reason, int(time.time()))).lastrowid
        finally:
            db.close()
        sent = ask_admins(body.get("admin"), "%s asks for the project %s on %s" % (AUTH.name_of(email) or email, ns, CLUSTER_NAME),
                          "%s (%s) says the namespace %s on %s is theirs:\n\n%s" % (AUTH.name_of(email) or email, email, ns, CLUSTER_NAME, reason),
                          "%s/#claim=%d" % (PUBLIC_URL, cid))
        AUTH.log(email, "asked for a project", "%s · %s · sent to %s" % (ns, reason[:120], sent))
        return None

    @staticmethod
    def _grant(own, ns):
        """This person's own limited account gets the ordinary student rights in one more namespace."""
        try:
            kube_send("POST", "/apis/rbac.authorization.k8s.io/v1/namespaces/%s/rolebindings" % ns, {
                "apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
                "metadata": {"name": "cluster-watch-" + own[2:], "labels": {MANAGED_LABEL: "cluster-watch"}},
                "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "nst-student-edit"},
                "subjects": [{"kind": "ServiceAccount", "name": "u-" + own[2:], "namespace": own}]})
        except urllib.error.HTTPError as e:
            if e.code != 409:
                print("could not grant %s access to %s: %s %s" % (own, ns, e.code, e.read()[:200]), flush=True)
                return "The cluster refused to give the access (%d)." % e.code
        return None

    def hand_over(self, email, ns, by, ip=""):
        """Put a namespace that is provably this person's under Your work, next to their own."""
        try:
            own, _ = self._acc(email)
        except PermissionError:
            return
        if own == ns or self._grant(own, ns):
            return
        db = AUTH._open()
        with db:
            db.execute("INSERT OR IGNORE INTO spaces VALUES(?,?,?,?)", (email, ns, by, int(time.time())))
        db.close()

    def settle(self, email, by, ip=""):
        """Give this person the running of every project an admin has linked to their address. Safe to repeat. Does
        nothing until they have signed up; it is called again when they do, so a project can be linked in advance."""
        db = AUTH._open()
        mine = {r[0] for r in db.execute("SELECT bucket FROM owners WHERE email=?", (email,))}
        db.close()
        given = []
        for b in COLLECTOR.adm_obj.get("buckets", []):
            if b["id"] in mine and b.get("kind") != "platform":   # never the cluster's own services
                for ns in b.get("namespaces", []):
                    if ns not in self.spaces(email):
                        self.hand_over(email, ns, by, ip)
                        if ns in self.spaces(email):
                            given.append(ns)
        if given:
            AUTH.log(email, "project handed over", "%s · by %s" % (", ".join(given), by), ip)
            notify(email, "A project on %s is now yours to manage" % CLUSTER_NAME,
                   "%s now appears under Your work on the dashboard, next to your own namespace. It kept running throughout." % ", ".join(given))
        return given

    def buckets_of(self, email):
        """What an admin sees for one person: each project tied to them, with what it is using right now."""
        db = AUTH._open()
        mine = {r[0] for r in db.execute("SELECT bucket FROM owners WHERE email=?", (email,))}
        acc = db.execute("SELECT namespace FROM accounts WHERE email=?", (email,)).fetchone()
        db.close()
        own, manage = (acc[0] if acc else ""), set(self.spaces(email))
        if own:
            mine.add(own[2:])
        out = []
        for b in COLLECTOR.adm_obj.get("buckets", []):
            if b["id"] in mine or set(b.get("namespaces", [])) & (manage | {own}):
                out.append({"id": b["id"], "namespaces": b.get("namespaces", []), "running": b.get("running", 0), "pending": b.get("pending", 0),
                            "failed": b.get("failed", 0), "cpu": b.get("cpu", 0), "mem": b.get("mem", 0), "own": own in b.get("namespaces", []),
                            "manages": sorted(set(b.get("namespaces", [])) & (manage | {own}))})
        return out

    def claims(self, email=None):
        db = AUTH._open()
        q = ("SELECT * FROM claims WHERE email=? ORDER BY id DESC LIMIT 20", (email,)) if email else \
            ("SELECT * FROM claims ORDER BY (status='pending') DESC, id DESC LIMIT 100", ())
        cols = [c[1] for c in db.execute("PRAGMA table_info(claims)")]
        out = [dict(zip(cols, r)) for r in db.execute(*q)]
        db.close()
        return out

    def decide_claim(self, cid, approve, by, ip=""):
        db = AUTH._open()
        cols = [c[1] for c in db.execute("PRAGMA table_info(claims)")]
        row = db.execute("SELECT * FROM claims WHERE id=? AND status='pending'", (cid,)).fetchone()
        db.close()
        if not row:
            return "That has already been answered."
        c = dict(zip(cols, row))
        email, ns = c["email"], c["namespace"]
        if approve:
            try:
                own, _ = self._acc(email)
            except PermissionError:
                return "That person has no live namespace of their own yet, so there is no account to give the access to."
            err = self._grant(own, ns)
            if err:
                return err
            b = next((b for b in COLLECTOR.adm_obj.get("buckets", []) if ns in b.get("namespaces", [])), None)
            if b:
                AUTH.link(email, b["id"], True, by, ip)
        db = AUTH._open()
        with db:
            db.execute("UPDATE claims SET status=?, decided_by=?, decided=? WHERE id=?", ("approved" if approve else "declined", by, int(time.time()), cid))
            if approve:
                db.execute("INSERT OR IGNORE INTO spaces VALUES(?,?,?,?)", (email, ns, by, int(time.time())))
        db.close()
        AUTH.log(by, "approved project request" if approve else "declined project request", "%s -> %s" % (ns, email), ip)
        notify(email, "Your request for %s was %s" % (ns, "approved" if approve else "declined"),
               ("The project %s on %s is now on your page under Your work: you can see it, open logs and a terminal, and stop, start or remove what runs there."
                if approve else "An admin declined your request for the project %s on %s. Reply to them if that is wrong.") % (ns, CLUSTER_NAME))
        return None

    def remove_folder(self, email):
        """Delete the saved folder and everything in it. Refused while anything still uses it."""
        ns, tok = self._acc(email)
        try:
            pods = kube_as(tok, "GET", "/api/v1/namespaces/%s/pods?labelSelector=%s%%3D1" % (ns, urllib.parse.quote(self.HOME_LABEL, safe="")))["items"]
            if any(self._pod_state(p) in ("Pending", "Running") for p in pods):
                return "Something is still using the folder. Remove those apps first."
            kube_as(tok, "DELETE", "/api/v1/namespaces/%s/persistentvolumeclaims/home" % ns)
        except urllib.error.HTTPError as e:
            return self._explain(e)
        AUTH.log(email, "deleted saved folder", ns)
        return None

    def logs(self, email, pod):
        if not re.fullmatch(r"[a-z0-9]([a-z0-9.-]{0,250}[a-z0-9])?", pod):
            return "Unknown pod."
        ns, tok = self._acc(email)
        try:
            return kube_as(tok, "GET", "/api/v1/namespaces/%s/pods/%s/log?tailLines=300" % (ns, pod), raw=True) or "(no output yet)"
        except urllib.error.HTTPError as e:
            return self._explain(e)


class GitHubLink:
    """Lets someone who used the cluster before this page existed prove which GitHub account is theirs,
    once, so their existing namespaces attach to their verified e-mail. Uses GitHub's device sign-in:
    no callback address and no app secret; the access token is used for one lookup and thrown away."""

    def __init__(self):
        self.pending = {}  # email -> (device_code, expires)
        self.web = {}      # email -> (nonce, expires): a sign-in this person started here and has not finished
        self.key = secrets.token_bytes(32)

    web_on = staticmethod(lambda: bool(GITHUB_CLIENT_ID and GITHUB_CLIENT_SECRET and GITHUB_CALLBACK and PUBLIC_URL))

    def _sig(self, text):
        return hmac.new(self.key, text.encode(), hashlib.sha256).hexdigest()

    def go(self, email):
        """Where to send this person on GitHub. The state names them, so only their own session can finish it."""
        nonce, exp = secrets.token_urlsafe(16), int(time.time()) + 600
        self.web[email] = (nonce, exp)
        text = "%s|%s|%d" % (email, nonce, exp)
        state = base64.urlsafe_b64encode(text.encode()).decode().rstrip("=") + "." + self._sig(text)
        return {"go": "https://github.com/login/oauth/authorize?" + urllib.parse.urlencode({
            "client_id": GITHUB_CLIENT_ID, "redirect_uri": GITHUB_CALLBACK, "scope": "read:user", "state": state, "allow_signup": "false"})}

    # -- signing in with a GitHub account that was connected earlier

    def login_start(self):
        """(where to send the browser, the value to remember in its cookie)."""
        nonce, exp = secrets.token_urlsafe(16), int(time.time()) + 600
        text = "~login|%s|%d" % (nonce, exp)
        state = base64.urlsafe_b64encode(text.encode()).decode().rstrip("=") + "." + self._sig(text)
        return "https://github.com/login/oauth/authorize?" + urllib.parse.urlencode({
            "client_id": GITHUB_CLIENT_ID, "redirect_uri": GITHUB_CALLBACK, "scope": "read:user", "state": state, "allow_signup": "false"}), nonce

    def _token(self, code):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", str(code)):
            return None
        d = self._post("https://github.com/login/oauth/access_token", {
            "client_id": GITHUB_CLIENT_ID, "client_secret": GITHUB_CLIENT_SECRET, "code": code, "redirect_uri": GITHUB_CALLBACK})
        return d.get("access_token")

    @staticmethod
    def _user(token):
        req = urllib.request.Request("https://api.github.com/user", headers={
            "Authorization": "Bearer " + token, "Accept": "application/vnd.github+json", "User-Agent": "cluster-dashboard"})
        user = json.loads(urllib.request.urlopen(req, timeout=15).read())
        return int(user["id"]), str(user["login"])

    def login_finish(self, code, state, cookie_nonce, ip):
        """Returns {"email": ...} when this GitHub account may sign in, else {"error": ...}."""
        try:
            raw, _, sig = str(state).partition(".")
            text = base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4)).decode()
            tag, nonce, exp = text.split("|")
            good = tag == "~login" and hmac.compare_digest(sig, self._sig(text)) and float(exp) > time.time() \
                and bool(cookie_nonce) and hmac.compare_digest(nonce, cookie_nonce)
        except Exception:
            good = False
        if not good:  # not started from this browser a moment ago
            return {"error": "That sign-in did not start here, or took too long. Press Sign in with GitHub again."}
        token = self._token(code)
        if not token:
            return {"error": "GitHub did not confirm it. Try again."}
        gid, login = self._user(token)
        now = int(time.time())
        db = AUTH._open()
        row = db.execute("SELECT email, verified FROM people WHERE github_id=?", (gid,)).fetchone()
        db.close()
        email, verified = (row[0], row[1] or 0) if row else ("", 0)
        if not email:  # connected on the other cluster: the link counts here too
            other = FED.github_elsewhere(gid)
            if other and AUTH.allowed(other["email"]):
                email, verified = other["email"], int(other.get("verified") or 0)
                db = AUTH._open()
                with db:
                    db.execute("INSERT INTO people(email, first_seen, last_seen, logins, verified) VALUES(?,?,?,0,?) ON CONFLICT(email) DO NOTHING",
                               (email, now, now, verified))
                    db.execute("UPDATE people SET github_id=?, github_login=?, verified=MAX(COALESCE(verified,0),?) WHERE email=? AND github_id IS NULL",
                               (gid, login, verified, email))
                db.close()
        if not email:  # first time here: GitHub is proven, the institute address is not yet
            old = sorted(self.earlier_work(gid, login))
            return {"need_email": True, "login": login, "old": old, "pending": self.pending_pass(gid, login)}
        if not AUTH.allowed(email):
            return {"error": "The address this GitHub account is connected to can no longer sign in here."}
        if now - verified > REVERIFY_DAYS * 86400:
            AUTH.log(email, "GitHub sign-in paused", "e-mail not confirmed for %d days" % REVERIFY_DAYS, ip)
            return {"need_email": True, "login": login, "old": [], "stale": REVERIFY_DAYS, "pending": self.pending_pass(gid, login)}
        db = AUTH._open()
        with db:
            db.execute("UPDATE people SET last_seen=?, logins=logins+1, github_login=? WHERE email=?", (now, login, email))
        db.close()
        AUTH.log(email, "signed in", "with GitHub @" + login, ip)
        if AUTH.name_of(email):
            PROV.ensure(email)
        return {"email": email}

    def finish(self, email, code, state, ip):
        try:
            raw, _, sig = str(state).partition(".")
            text = base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4)).decode()
            who, nonce, exp = text.split("|")
            good = hmac.compare_digest(sig, self._sig(text)) and float(exp) > time.time()
        except Exception:
            good = False
        mine = self.web.get(email, ("", 0))
        if not good or who != email or not hmac.compare_digest(nonce, mine[0]):
            AUTH.log(email, "GitHub link refused", "the sign-in was not started from this session", ip)
            return {"error": "That GitHub sign-in was not started from this session. Press Connect GitHub and try again."}
        self.web.pop(email, None)
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", str(code)):
            return {"error": "GitHub did not confirm it. Start again."}
        d = self._post("https://github.com/login/oauth/access_token", {
            "client_id": GITHUB_CLIENT_ID, "client_secret": GITHUB_CLIENT_SECRET, "code": code, "redirect_uri": GITHUB_CALLBACK})
        if d.get("error") or not d.get("access_token"):
            return {"error": "GitHub did not confirm it (%s). Start again." % d.get("error", "no answer")}
        return self._link(email, d["access_token"], ip)

    @staticmethod
    def _post(url, fields):
        req = urllib.request.Request(url, data=urllib.parse.urlencode(fields).encode(), headers={"Accept": "application/json"})
        try:
            return json.loads(urllib.request.urlopen(req, timeout=15).read())
        except urllib.error.HTTPError as e:  # GitHub answers refusals with a 4xx and a JSON body
            try:
                return json.loads(e.read())
            except ValueError:
                return {"error": "http_%d" % e.code}

    def start(self, email):
        if not GITHUB_CLIENT_ID:
            return {"error": "GitHub linking is not set up on this site."}
        if self.web_on():
            return self.go(email)
        d = self._post("https://github.com/login/device/code", {"client_id": GITHUB_CLIENT_ID})
        if d.get("error"):
            return {"error": "GitHub linking is not switched on yet. Ask an admin." if d["error"] == "device_flow_disabled"
                    else "GitHub said: %s" % d.get("error_description", d["error"])}
        self.pending[email] = (d["device_code"], time.time() + int(d.get("expires_in", 900)))
        return {"code": d["user_code"], "url": d["verification_uri"], "interval": int(d.get("interval", 5))}

    def poll(self, email, ip):
        code, until = self.pending.get(email, ("", 0))
        if not code or until < time.time():
            self.pending.pop(email, None)
            return {"error": "That took too long. Start again."}
        d = self._post("https://github.com/login/oauth/access_token", {
            "client_id": GITHUB_CLIENT_ID, "device_code": code, "grant_type": "urn:ietf:params:oauth:grant-type:device_code"})
        if d.get("error") in ("authorization_pending", "slow_down"):
            return {"waiting": True}
        self.pending.pop(email, None)
        if d.get("error") or not d.get("access_token"):
            return {"error": "GitHub did not confirm it (%s). Start again." % d.get("error", "no answer")}
        return self._link(email, d["access_token"], ip)

    def _link(self, email, token, ip):
        """Look up whose GitHub account the token is, once, and attach it to this e-mail. The token is not kept."""
        gid, login = self._user(token)
        return self._attach(email, gid, login, ip)

    # Someone who proved a GitHub account but has no e-mail on record yet: remembered in their browser for a few
    # minutes (signed, so it cannot be forged) while they confirm their address.
    def pending_pass(self, gid, login):
        text = "~ghp|%d|%s|%d" % (gid, login, time.time() + 900)
        return base64.urlsafe_b64encode(text.encode()).decode().rstrip("=") + "." + self._sig(text)

    def read_pending(self, value):
        try:
            raw, _, sig = str(value).partition(".")
            text = base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4)).decode()
            tag, gid, login, exp = text.split("|")
            if tag == "~ghp" and hmac.compare_digest(sig, self._sig(text)) and float(exp) > time.time():
                return int(gid), login
        except Exception:
            pass
        return None

    def earlier_work(self, gid, login):
        """Buckets on this cluster that belong to this GitHub account from before the dashboard."""
        found = set()
        try:  # the Rancher account that signs in with this GitHub identity, and the namespaces recorded as its own
            for u in kube_get("/apis/management.cattle.io/v3/users")["items"]:
                if "githubapp_user://%d" % gid in (u.get("principalIds") or []) or "github_user://%d" % gid in (u.get("principalIds") or []):
                    found |= COLLECTOR.rancher_owned.get(u["metadata"]["name"], set())
        except Exception as e:
            print("rancher user lookup failed: %s" % e, flush=True)
        if login.lower() in COLLECTOR.split_buckets:  # workloads deployed under their GitHub name
            found.add(login.lower())
        found.discard("")
        return found

    def _attach(self, email, gid, login, ip):
        """Tie a proven GitHub account to a proven e-mail address, and settle what that person has on this cluster:
        an earlier namespace of theirs becomes their account here; only someone with none gets a new one."""
        db = AUTH._open()
        try:
            other = db.execute("SELECT email FROM people WHERE github_id=? AND email!=?", (gid, email)).fetchone()
            if other:
                AUTH.log(email, "GitHub link refused", "@%s is already linked to another address" % login, ip)
                return {"error": "That GitHub account is already linked to a different e-mail address. Ask an admin if that is wrong."}
            with db:
                db.execute("UPDATE people SET github_id=?, github_login=? WHERE email=?", (gid, login, email))
        finally:
            db.close()
        found = self.earlier_work(gid, login)
        for bucket in sorted(found):
            AUTH.link(email, bucket, True, "github:@" + login, ip)
        spaces = [ns for b in COLLECTOR.adm_obj.get("buckets", []) if b["id"] in found for ns in b.get("namespaces", [])]
        if PROVISION == "live" and email not in ADMIN_EMAILS and not PROV.has_account(email):
            old = next((ns for ns in sorted(spaces) if ns.startswith("s-")), None)
            if old:  # their own student namespace from before: it becomes their account, no second one is made
                PROV.adopt_namespace(email, old, "github:@" + login)
        if not AUTH.name_of(email):
            # The GitHub username becomes their name here; nobody is asked to invent one. Made to fit a namespace
            # name, and numbered if someone already holds it.
            base = re.sub(r"[^a-z0-9-]", "", login.lower())
            base = re.sub(r"-{2,}", "-", base).strip("-")
            if not base[:1].isalpha():
                base = "u" + base
            if len(base) < 3:
                base += "-gh"
            base = base[:20].strip("-")
            for cand in [base] + ["%s-%d" % (base[:17].strip("-"), i) for i in range(2, 60)]:
                err = AUTH.set_name(email, cand, ip, need_github=True)
                if not err or "taken" not in err:
                    break
            if err:
                print("no name could be set for %s from @%s: %s" % (email, login, err), flush=True)
        AUTH.log(email, "linked GitHub", "@%s -> %s" % (login, ", ".join(sorted(found)) or "no existing namespace found"), ip)
        GATE.allow(gid, email)
        if True:
            PROV.ensure(email)
            WORK.settle(email, "an admin's earlier link", ip)   # projects an admin tied to this address before they signed up
            mine = (PROV.mine(email).get("account") or {}).get("namespace")
            for ns in spaces[:8]:  # anything else that is provably theirs is handed to them to manage as well
                if ns != mine and PROVISION == "live":
                    WORK.hand_over(email, ns, "github:@" + login, ip)
        if found and PROVISION != "live":  # they already have compute: drop the namespace that was only planned
            db = PROV._open()
            with db:
                db.execute("DELETE FROM accounts WHERE email=? AND status!='stopped'", (email,))
            db.close()
        return {"login": login, "buckets": sorted(found)}


class RancherGate:
    NOTE = "cluster-watch/switched-off"   # on the accounts this dashboard switched off, so only those are switched back on
    USERS = "/apis/management.cattle.io/v3/users"

    @staticmethod
    def _gid(user):
        return next((int(p.rsplit("/", 1)[1]) for p in user.get("principalIds") or []
                     if p.startswith(("githubapp_user://", "github_user://")) and p.rsplit("/", 1)[1].isdigit()), 0)

    def plan(self):
        """Every GitHub sign-in in Rancher with what should happen to it. Raises if Rancher cannot be read safely."""
        admins = {b.get("userName") for b in kube_get("/apis/management.cattle.io/v3/globalrolebindings")["items"]
                  if b.get("globalRoleName") in ("admin", "restricted-admin")}
        db = AUTH._open()
        known = {r[0]: (r[1], r[2] or 0) for r in db.execute("SELECT github_id, email, verified FROM people WHERE github_id IS NOT NULL")}
        db.close()
        away, sure = FED.github_map()
        out, fresh = [], time.time() - REVERIFY_DAYS * 86400
        for u in kube_get(self.USERS)["items"]:
            gid = self._gid(u)
            if not gid:
                continue  # local and system accounts are never touched
            uid, (email, verified) = u["metadata"]["name"], known.get(gid, ("", 0))
            there = away.get(gid)
            if there and (not email or there[0] == email):  # identified on the other cluster, or confirmed there more recently
                email, verified = there[0], max(verified, there[1])
            exempt = "Rancher admin" if uid in admins else ""
            stale = bool(email) and verified < fresh   # the address has not proved itself for too long: confirm it again
            ours = self.NOTE in (u["metadata"].get("annotations") or {})
            out.append({"rancher": uid, "github_id": gid, "email": email, "enabled": u.get("enabled") is not False, "exempt": exempt,
                        "ours": ours, "stale": stale,
                        "want": bool(email and not stale and (AUTH.allowed(email) or email in ADMIN_EMAILS)) or bool(exempt)})
            # the other cluster did not answer, and it may be the one that knows this person: leave the account as it is
            out[-1]["unsure"] = not sure and not out[-1]["want"]
        return out

    def _set(self, uid, on):
        kube_send("PATCH", "%s/%s" % (self.USERS, uid), {
            "enabled": on, "metadata": {"annotations": {self.NOTE: None if on else str(int(time.time()))}}}, "application/merge-patch+json")

    def tick(self):
        if RANCHER_GATE != "enforce":
            return
        try:
            rows = self.plan()
        except Exception as e:  # cannot tell who is an admin or who is who: change nothing
            print("rancher gate skipped: %s: %s" % (type(e).__name__, e), flush=True)
            return
        for r in rows:
            try:
                if r["enabled"] and not r["want"]:
                    if r["unsure"]:
                        continue
                    self._set(r["rancher"], False)
                    AUTH.log(r["email"] or "system", "Rancher account switched off", "%s · GitHub id %d · %s" % (
                        r["rancher"], r["github_id"], "e-mail not confirmed for %d days" % REVERIFY_DAYS if r["stale"] else "no institute e-mail behind it yet"))
                elif not r["enabled"] and r["want"] and r["ours"]:
                    self._set(r["rancher"], True)
                    AUTH.log(r["email"] or "system", "Rancher account switched on", r["rancher"])
            except urllib.error.HTTPError as e:
                print("rancher gate could not change %s: %s %s" % (r["rancher"], e.code, e.read()[:200]), flush=True)

    def allow(self, gid, email):
        """Someone has just tied this GitHub account to their address here: let them back into Rancher at once."""
        if RANCHER_GATE != "enforce":
            return
        try:
            for u in kube_get(self.USERS)["items"]:
                if self._gid(u) == gid and u.get("enabled") is False and self.NOTE in (u["metadata"].get("annotations") or {}):
                    self._set(u["metadata"]["name"], True)
                    AUTH.log(email, "Rancher account switched on", u["metadata"]["name"])
        except Exception as e:
            print("rancher gate could not switch on GitHub id %s: %s: %s" % (gid, type(e).__name__, e), flush=True)


GATE = RancherGate()
PROV = Provisioner(STORE.path)
GITHUB = GitHubLink()
WORK = Workspace()

class Federation:
    """The dashboards of two clusters acting as one for the person using them: either site can start and
    manage that person's work on the other cluster, and nobody holds GPUs on both at once. The
    clusters themselves stay separate; only these requests, authenticated by PEER_TOKEN, cross over."""

    @staticmethod
    def peers():
        return [p for p in PEERCACHE.peers if str(p.get("url", "")).startswith(("https://", "http://"))] if PEER_TOKEN else []

    def peer(self, cid):
        return next((p for p in self.peers() if PeerCache._slug(p["name"]) == cid), None)

    @staticmethod
    def call(p, email, op, args=None, timeout=25):
        body = json.dumps({"email": email, "op": op, "args": args or {}, "name": AUTH.name_of(email), "from": CLUSTER_NAME}).encode()
        req = urllib.request.Request(p["url"].rstrip("/") + "/api/peer/do", data=body, method="POST", headers={
            "Authorization": "Bearer " + PEER_TOKEN, "Content-Type": "application/json", "User-Agent": "cluster-watch-peer/1.0"})
        return json.loads(urllib.request.urlopen(req, timeout=timeout).read())

    asked = {}

    def name_elsewhere(self, email):
        """The name this address already has on another cluster, or ''. Asked at most once a minute per person."""
        if time.time() - self.asked.get(email, 0) < 60:
            return ""
        self.asked[email] = time.time()
        for p in self.peers():
            try:
                name = self.call(p, email, "name", timeout=8).get("name")
                if name:
                    return name
            except Exception as e:
                print("could not ask %s for the name of %s: %s: %s" % (p["name"], email, type(e).__name__, e), flush=True)
        return ""

    def github_elsewhere(self, gid):
        """{"email", "verified"} if this GitHub account is connected on another cluster, else None."""
        for p in self.peers():
            try:
                out = self.call(p, "", "ghwho", {"id": gid}, timeout=8)
                if out.get("email"):
                    return out
            except Exception as e:
                print("could not ask %s about a GitHub account: %s: %s" % (p["name"], type(e).__name__, e), flush=True)
        return None

    gh_seen = (0, {}, False)

    def github_map(self):
        """({GitHub id: (email, last confirmed, name)} from the other clusters, True if every one of them answered).
        A person identifies once, on either cluster; the Rancher rule on this one must know them as well."""
        if time.time() - self.gh_seen[0] < 60:
            return self.gh_seen[1], self.gh_seen[2]
        out, sure = {}, True
        for p in self.peers():
            try:
                for gid, email, verified, name in self.call(p, "", "ghmap", timeout=8)["people"]:
                    if email and (gid not in out or verified > out[gid][1]):
                        out[int(gid)] = (email, verified or 0, name or "")
            except Exception as e:
                sure = False
                print("could not ask %s who is who: %s: %s" % (p["name"], type(e).__name__, e), flush=True)
        Federation.gh_seen = (time.time(), out, sure)
        return out, sure

    def name_taken_elsewhere(self, email, name):
        """Name of a cluster where a different address holds this name, or ''. A silent cluster never blocks."""
        for p in self.peers():
            try:
                if self.call(p, email, "name", {"name": name}, timeout=8).get("taken"):
                    return p["name"]
            except Exception:
                pass
        return ""

    def gpu_elsewhere(self, email, kind="gpu"):
        """Name of another cluster where this person has work of this kind (cpu or gpu) running, or ''. The two kinds
        are separate allowances. Only waiting there does not count: a person may wait on both, and the first to start
        wins. A cluster that does not answer never blocks anyone: each one must keep working on its own."""
        for p in self.peers():
            try:
                if self.call(p, email, "busy", timeout=8).get(kind):  # an older dashboard only reports "gpu"
                    return p["name"]
            except Exception as e:
                print("could not ask %s whether %s has %s work there: %s: %s" % (p["name"], email, kind, type(e).__name__, e), flush=True)
        return ""

    @staticmethod
    def _join(email, name, via):
        """Make sure a person vouched for by a peer has a name and a namespace here. Returns an error or None."""
        if PROVISION == "off":
            return "%s is not giving out compute yet." % CLUSTER_NAME
        now = int(time.time())
        db = AUTH._open()
        with db:
            db.execute("INSERT INTO people(email, first_seen, last_seen, logins) VALUES(?,?,?,0) ON CONFLICT(email) DO NOTHING", (email, now, now))
        db.close()
        if not AUTH.name_of(email):
            name = name if AUTH.NAME_RE.fullmatch(name or "") else "user"
            err = "no name"
            for cand in [name] + ["%s-%d" % (name[:17], i) for i in range(2, 40)]:  # same name as at home unless taken here
                err = AUTH.set_name(email, cand, "via " + via)
                if not err or "taken" not in err:
                    break
            if err:
                return "Your account on %s could not be set up: %s" % (CLUSTER_NAME, err)
        else:
            PROV.ensure(email, vouched=True)
        acc = PROV.mine(email).get("account")
        if not acc:
            return "%s could not set up a namespace for you." % CLUSTER_NAME
        if acc["status"] != "active":
            return "%s is full right now. You are in its queue and will be e-mailed when your namespace there is ready." % CLUSTER_NAME
        return None

    def handle(self, body):
        """A peer dashboard acting for a person it has signed in. Never for admins, never beyond what that person could do here."""
        email, op, args = str(body.get("email", "")).strip().lower(), body.get("op"), body.get("args") or {}
        via = str(body.get("from", "another cluster"))[:60]
        if op == "ghwho" and isinstance(args, dict):  # which address a GitHub account is connected to here (read-only)
            db = AUTH._open()
            row = db.execute("SELECT email, verified, github_login FROM people WHERE github_id=?", (int(args.get("id") or 0),)).fetchone()
            db.close()
            return {"email": row[0], "verified": row[1] or 0, "login": row[2]} if row else {}
        if op == "ghmap":  # every GitHub account connected to an address here (read-only), so the Rancher rule knows them too
            db = AUTH._open()
            rows = [[r[0], r[1], r[2] or 0, r[3] or ""] for r in db.execute(
                "SELECT github_id, email, verified, name FROM people WHERE github_id IS NOT NULL")]
            db.close()
            return {"people": rows}
        if op == "name" and isinstance(args, dict) and (AUTH.allowed(email) or email in ADMIN_EMAILS):
            # read-only: the name this address has here, and whether a name is held here by a different address
            want = str(args.get("name", "")).strip().lower()
            return {"name": AUTH.name_of(email), "taken": bool(want) and any(n == want and e != email for e, n in AUTH.names().items())}
        if not isinstance(args, dict) or not AUTH.allowed(email) or email in ADMIN_EMAILS:
            return {"error": "That address cannot use %s." % CLUSTER_NAME}
        try:
            if op == "busy":
                st = WORK.gpu_state(email)
                return {"gpu": st["gpu"]["held"], "cpu": st["cpu"]["held"], "since": st["gpu"]["since"], "queued": st["queued"], "kinds": 2}
            if op == "yield":  # they have work of this kind running over there now: whoever started first keeps theirs
                kind = "cpu" if args.get("kind") == "cpu" else "gpu"
                st = WORK.gpu_state(email)[kind]
                if st["held"] and (st["since"], CLUSTER_ID) < (float(args.get("since") or 0), str(args.get("cluster", ""))):
                    return {"held_since": st["since"], "paused": []}
                return {"held_since": 0, "paused": WORK.give_way(email, via, kind)}
            if op == "spec":
                return WORK.spec(email, str(args.get("name", "")))
            if op == "events":
                return WORK.events(email, str(args.get("name", "")), str(args.get("space") or "") or None)
            if op == "allowance":
                gpu, expires = PROV.gpu_grant(email)
                return {"gpu": gpu, "expires": expires}
            if op == "work":
                return WORK.overview(email)
            if op in ("deploy", "request"):
                err = self._join(email, str(body.get("name", "")), via)
                if not err:
                    err = WORK.deploy(email, args) if op == "deploy" else PROV.request(email, args)
            elif op == "app":
                err = WORK.act(email, str(args.get("name", "")), str(args.get("action", "restart")), str(args.get("space") or "") or None)
            elif op == "edit":
                err = WORK.edit(email, args)
            elif op == "folder":
                err = WORK.remove_folder(email) if args.get("action") == "delete" else "bad request"
            elif op == "ssh" and args.get("action") == "reset":
                err = SSH.reset(email, "through " + via)
            else:
                err = "bad request"
        except PermissionError as e:
            err = str(e)
        if not err and op != "request":
            AUTH.log(email, "acted through " + via, op)
        return {"ok": not err, "error": err}

    def do(self, cid, email, op, args):
        """One action for a person on this cluster or on a peer; always answers with a dict."""
        if cid in ("", CLUSTER_ID):
            try:
                if op == "spec":
                    return WORK.spec(email, args["name"])
                err = WORK.deploy(email, args) if op == "deploy" else WORK.act(email, args["name"], "delete")
            except PermissionError as e:
                err = str(e)
            return {"ok": not err, "error": err}
        peer = self.peer(cid)
        if not peer or email in ADMIN_EMAILS:
            return {"error": "That cluster cannot be used from here."}
        try:
            return self.call(peer, email, op, args)
        except Exception as e:
            print("%s on %s failed: %s: %s" % (op, peer["name"], type(e).__name__, e), flush=True)
            return {"error": "%s is not answering right now. Try again in a moment." % peer["name"]}

    def move(self, email, name, src, dst):
        """Take something that is still waiting for a GPU on one cluster and start it on another instead.
        It is started there first and only then removed here, so a refusal leaves everything as it was."""
        if (src or CLUSTER_ID) == (dst or CLUSTER_ID):
            return "It is already on that cluster."
        spec = self.do(src, email, "spec", {"name": name})
        if spec.get("error"):
            return spec["error"]
        if not spec.pop("waiting", False):
            return "It is no longer waiting, so it stays where it is."
        out = self.do(dst, email, "deploy", spec)
        if out.get("error"):
            return out["error"]
        gone = self.do(src, email, "app", {"name": name, "action": "delete"})
        AUTH.log(email, "moved GPU work", "%s: %s -> %s" % (name, src or CLUSTER_ID, dst or CLUSTER_ID))
        return "It has started on the other cluster, but the waiting copy could not be removed: remove it yourself." if gone.get("error") else None

    def run_forever(self):
        """When someone here is given a GPU, tell the other clusters, so that whatever they still had waiting
        there is paused and the GPU goes to the next person. If both started at once, the earlier one keeps it."""
        settled = {}
        while True:
            time.sleep(10)
            try:
                if PROVISION != "live" or not self.peers() or time.time() - COLLECTOR.gpu_seen > 90:
                    continue
                holders = dict(COLLECTOR.gpu_holders)
                settled = {key: t for key, t in settled.items() if holders.get(key) == t}
                fresh = {key: t for key, t in holders.items() if key not in settled}
                if not fresh:
                    continue
                owner = PROV.owners()
                for (ns, kind), since in fresh.items():
                    email = owner.get(ns)
                    if not email or email in ADMIN_EMAILS:
                        settled[(ns, kind)] = since
                        continue
                    ok = True
                    for p in self.peers():
                        try:
                            if kind == "cpu" and self.call(p, email, "busy", timeout=8).get("kinds") != 2:
                                continue  # an older dashboard there only knows the GPU rule: leave its work alone
                            out = self.call(p, email, "yield", {"since": since, "cluster": CLUSTER_ID, "kind": kind}, timeout=15)
                            if out.get("held_since"):
                                WORK.give_way(email, p["name"], kind)
                        except Exception as e:
                            ok = False
                            print("could not tell %s that %s holds a GPU here: %s: %s" % (p["name"], email, type(e).__name__, e), flush=True)
                    if ok:
                        settled[(ns, kind)] = since
            except Exception as e:
                print("gpu hand-over loop failed: %s: %s" % (type(e).__name__, e), flush=True)

    # A terminal or log stream on the other cluster: the browser connects to that cluster's dashboard
    # directly, carrying a pass that this dashboard signed and that is good for one minute.
    @staticmethod
    def _sig(text):
        return hmac.new(PEER_TOKEN.encode(), ("stream:" + text).encode(), hashlib.sha256).hexdigest()

    def ticket(self, email, kind, pod):
        text = "%s|%s|%s|%d" % (email, kind, pod, time.time() + 60)
        return base64.urlsafe_b64encode(text.encode()).decode() + "." + self._sig(text)

    def read_ticket(self, ticket, kind, pod):
        """The e-mail address a valid pass was issued to, or None."""
        try:
            raw, _, sig = ticket.partition(".")
            text = base64.urlsafe_b64decode(raw.encode()).decode()
            email, k, p, exp = text.split("|")
            if PEER_TOKEN and hmac.compare_digest(sig, self._sig(text)) and k == kind and p == pod and float(exp) > time.time() \
                    and AUTH.allowed(email) and email not in ADMIN_EMAILS:
                return email
        except Exception:
            pass
        return None


FED = Federation()

STATIC = {"xterm.js": "application/javascript", "addon-fit.js": "application/javascript", "xterm.css": "text/css"}
_static_cache = {}


def static_file(name):
    """(raw, gzipped) for one of the terminal widget's files, or None if this install does not have it."""
    if name not in _static_cache:
        try:
            with open(os.path.join(HERE, "static", name), "rb") as f:
                raw = f.read()
            _static_cache[name] = (raw, gzip.compress(raw, 6))
        except OSError:
            return None
    return _static_cache[name]


# ---------- the student guide (docs/*.md), served at /guide/ to anyone, signed in or not ----------
# In the cluster the updater puts docs/ into the code ConfigMap as guide.json, mounted as a folder at GUIDE_DIR so an
# edit to the guide shows within a minute without restarting the dashboard. Run locally, docs/ is read directly.
GUIDE_DIR = os.environ.get("GUIDE_DIR", os.path.join(HERE, "guide"))
_guide = {"at": 0.0, "pages": {}}


def guide_pages():
    if time.time() - _guide["at"] > 30:
        pages = {}
        try:
            with open(os.path.join(GUIDE_DIR, "guide.json"), encoding="utf-8") as f:
                pages = {k: v for k, v in json.load(f).items() if isinstance(v, str)}
        except (OSError, ValueError, AttributeError):
            try:
                folder = os.path.join(HERE, "docs")
                for n in os.listdir(folder):
                    if n.endswith(".md"):
                        with open(os.path.join(folder, n), encoding="utf-8") as f:
                            pages[n[:-3]] = f.read()
            except OSError:
                pass
        _guide.update(at=time.time(), pages=pages)
    return _guide["pages"]


def _md_inline(s):
    """One line of markdown to HTML. The text is escaped first, so nothing in a page can inject markup."""
    s = html.escape(s, quote=True)
    codes = []
    s = re.sub(r"`([^`]+)`", lambda m: codes.append(m.group(1)) or "\x00%d\x00" % (len(codes) - 1), s)

    def link(m):
        text, url = m.group(1), html.unescape(m.group(2))
        if not re.match(r"https?://", url):
            url = re.sub(r"\.md(#|$)", r"\1", url) or "./"
            if not re.fullmatch(r"[A-Za-z0-9._/#-]+", url):
                return text
            return '<a href="%s">%s</a>' % (html.escape(url), text)
        return '<a href="%s" target="_blank" rel="noopener">%s</a>' % (html.escape(url), text)
    s = re.sub(r"\[([^\]]+)\]\(([^)\s]+)\)", link, s)
    s = re.sub(r"&lt;(https?://[^\s&]+)&gt;", lambda m: '<a href="%s" target="_blank" rel="noopener">%s</a>' % (m.group(1), m.group(1)), s)
    s = re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", s)
    s = re.sub(r"(?<![\w*])\*([^*\s][^*]*)\*(?![\w*])", r"<i>\1</i>", s)
    return re.sub("\x00(\\d+)\x00", lambda m: "<code>%s</code>" % codes[int(m.group(1))], s)


def md_to_html(text):
    """The small part of markdown the guide uses: headings, paragraphs, lists, tables, code blocks."""
    out, para, lines, i = [], [], text.replace("\r", "").split("\n"), 0

    def flush():
        if para:
            out.append("<p>%s</p>" % _md_inline(" ".join(para)))
            para.clear()

    def cells(row):
        row = row.strip().strip("|")
        return [c.strip().replace("\\|", "|") for c in re.split(r"(?<!\\)\|", row)]
    while i < len(lines):
        ln = lines[i]
        if ln.startswith("```"):
            flush()
            j = i + 1
            while j < len(lines) and not lines[j].startswith("```"):
                j += 1
            out.append("<pre><code>%s</code></pre>" % html.escape("\n".join(lines[i + 1:j])))
            i = j + 1
            continue
        m = re.match(r"(#{1,4})\s+(.*)", ln)
        if m:
            flush()
            n = len(m.group(1))
            out.append("<h%d>%s</h%d>" % (n, _md_inline(m.group(2)), n))
        elif ln.startswith("|") and i + 1 < len(lines) and re.fullmatch(r"\s*\|?[\s:|-]+\|?\s*", lines[i + 1]):
            flush()
            head, rows, i = cells(ln), [], i + 2
            while i < len(lines) and lines[i].startswith("|"):
                rows.append(cells(lines[i]))
                i += 1
            out.append('<div class="tw"><table><tr>%s</tr>%s</table></div>' % (
                "".join("<th>%s</th>" % _md_inline(c) for c in head),
                "".join("<tr>%s</tr>" % "".join("<td>%s</td>" % _md_inline(c) for c in r) for r in rows)))
            continue
        elif re.match(r"\s*([-*]|\d+\.)\s+", ln):
            flush()
            tag = "ol" if re.match(r"\s*\d+\.", ln) else "ul"
            items = []
            while i < len(lines) and (re.match(r"\s*([-*]|\d+\.)\s+", lines[i]) or (lines[i].startswith("  ") and lines[i].strip() and items)):
                if re.match(r"\s*([-*]|\d+\.)\s+", lines[i]):
                    items.append(re.sub(r"\s*([-*]|\d+\.)\s+", "", lines[i], count=1))
                else:
                    items[-1] += " " + lines[i].strip()
                i += 1
            out.append("<%s>%s</%s>" % (tag, "".join("<li>%s</li>" % _md_inline(t) for t in items), tag))
            continue
        elif not ln.strip():
            flush()
        else:
            para.append(ln.strip())
        i += 1
    flush()
    return "\n".join(out)


GUIDE_PAGE = """<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>%(title)s · Cluster guide</title>
<style>
:root{--bg:#f4f4ef;--surface:#fff;--ink:#1c1f1d;--muted:#5d625f;--line:#dcdcd4;--code:#ecece5}
@media (prefers-color-scheme:dark){:root{--bg:#141615;--surface:#1c1f1d;--ink:#e8eae6;--muted:#9da29e;--line:#2e322f;--code:#262a27;color-scheme:dark}}
body{margin:0;background:var(--bg);color:var(--ink);font:16px/1.6 -apple-system,BlinkMacSystemFont,"Segoe UI",Inter,sans-serif}
.wrap{max-width:760px;margin:0 auto;padding:20px 16px 64px}
nav{display:flex;gap:14px;flex-wrap:wrap;align-items:center;font-size:14px;margin-bottom:22px;padding-bottom:12px;border-bottom:1px solid var(--line)}
nav b{font-size:16px;margin-right:auto}
a{color:var(--ink)}
h1{font-size:28px;line-height:1.25;margin:8px 0 14px}h2{font-size:20px;margin:30px 0 8px}h3{font-size:17px;margin:22px 0 6px}
code{background:var(--code);border-radius:5px;padding:1px 5px;font:13.5px ui-monospace,SFMono-Regular,Menlo,monospace}
pre{background:var(--code);border-radius:9px;padding:12px 14px;overflow-x:auto}pre code{padding:0;background:none}
.tw{overflow-x:auto}table{border-collapse:collapse;margin:10px 0;font-size:14.5px}
th,td{border:1px solid var(--line);padding:7px 10px;text-align:left;vertical-align:top}th{background:var(--surface)}
li{margin:3px 0}
</style></head><body><div class="wrap">
<nav><b><a href="/guide/" style="text-decoration:none">Cluster guide</a></b>
<a href="/">Dashboard</a><a href="%(slack)s" target="_blank" rel="noopener">Ask on Slack</a></nav>
%(body)s
</div></body></html>"""
HELP_SLACK = os.environ.get("HELP_SLACK", "https://app.slack.com/client/T09FPCZRNN4/C0CNLT1PWP5")


def guide_html(name):
    """The page as bytes, or None if there is no such page."""
    text = guide_pages().get(name or "index")
    if text is None:
        return None
    t = re.search(r"^#\s+(.*)$", text, re.M)
    return (GUIDE_PAGE % {"title": html.escape(t.group(1) if t else "Guide"), "slack": html.escape(HELP_SLACK),
                          "body": md_to_html(text)}).encode()


class Streams:
    """Terminals and live logs hold a thread and two connections each, so they are counted."""
    PER_PERSON, TOTAL = 6, 80

    def __init__(self):
        self.lock, self.open = threading.Lock(), collections.Counter()

    def enter(self, email):
        with self.lock:
            if self.open[email] >= self.PER_PERSON or sum(self.open.values()) >= self.TOTAL:
                return False
            self.open[email] += 1
            return True

    def leave(self, email):
        with self.lock:
            self.open[email] -= 1
            if self.open[email] <= 0:
                del self.open[email]


STREAMS = Streams()
SHELL = "command -v bash >/dev/null 2>&1 && exec bash; exec sh"
# Plugins: the ways of using the cluster that are not built in. Each is a small file under plugins/ in the repository
# (see plugins/README.md), so a student can add one with a pull request. They hold no code that runs in the dashboard:
#   connect - a button on a running container that runs the plugin's script inside it, in the terminal window
#   start   - a choice in the start form: an image that serves a web page, opened at the person's web address
# Either way the work is the person's own container in their own namespace, so it is counted and limited as usual.
PLUGIN_LABEL = "cluster-watch/plugin"
# A person's home base: one small container of their own that a connect plugin marked "home" opens for them, so they
# never have to start a container first. It has their saved folder and kubectl signed in as them (their namespace
# only), so from VS Code they can start and look at the rest of their work. It counts against their allowance.
HOME_NAME = "home-base"
HOME_IMAGE = os.environ.get("HOME_IMAGE", "buildpack-deps:bookworm-curl")
HOME_PATH = "/data/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
HOME_CMD = ("mkdir -p /data/bin; A=$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/'); "
            "[ -x /data/bin/kubectl ] || { curl -fsSL -o /data/bin/kubectl.new https://dl.k8s.io/release/v1.31.2/bin/linux/$A/kubectl "
            "&& chmod +x /data/bin/kubectl.new && mv /data/bin/kubectl.new /data/bin/kubectl; }; "
            "(command -v sshd >/dev/null 2>&1 || { apt-get update -qq; DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "
            "--no-install-recommends openssh-server; }) >/dev/null 2>&1 & "
            # the first process stays a shell that waits, so helpers that end after an SSH or VS Code session are cleared away
            "while :; do sleep 86400 & wait $!; done")
# The GPU twin of the home base: `ssh gpu.<cluster>` opens it once an admin has approved a GPU request, and it is
# stopped when that approval runs out. It takes one card's worth of what was approved and whatever cores and memory
# the person has free. The image is run as root so the SSH server and their own packages can be installed.
GPU_NAME = "gpu"
GPU_HOME_IMAGE = os.environ.get("GPU_HOME_IMAGE", "quay.io/jupyter/pytorch-notebook:cuda12-latest")
GPU_CMD = ("(command -v sshd >/dev/null 2>&1 || { apt-get update -qq; DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "
           "--no-install-recommends openssh-server; }) >/dev/null 2>&1 & while :; do sleep 86400 & wait $!; done")


def gpu_nodes():
    """Names of the machines that have a GPU."""
    try:
        return {n["metadata"]["name"] for n in kube_get("/api/v1/nodes")["items"]
                if str((n.get("status", {}).get("allocatable") or {}).get("nvidia.com/gpu", "0")) not in ("0", "")}
    except Exception as e:
        print("could not list GPU machines: %s: %s" % (type(e).__name__, e), flush=True)
        return set()


_ENVNAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,60}")
_PIMAGE = re.compile(r"[a-z0-9]([a-z0-9._/:@-]{0,250}[a-z0-9])?")


def read_plugins(folder):
    """The plugin files of a folder as one dict, each script read into "run". Used by the dashboard when it runs from
    a checkout, and by the deploy tools to make the single plugins.json a cluster is given."""
    out = {}
    for fn in sorted(os.listdir(folder)) if os.path.isdir(folder) else []:
        if fn.endswith(".json"):
            try:
                p = json.load(open(os.path.join(folder, fn)))
                if p.get("script"):
                    p["run"] = open(os.path.join(folder, os.path.basename(str(p["script"])))).read()
                out[fn[:-5]] = p
            except (OSError, ValueError, AttributeError) as e:
                print("plugin %s skipped: %s" % (fn, e), flush=True)
    return out


def clean_plugin(pid, p):
    """One plugin, checked and cut down to the fields we use; raises ValueError saying what is wrong with it."""
    def text(key, most, need=False):
        v = p.get(key, "")
        if not isinstance(v, str) or len(v) > most or (need and not v.strip()):
            raise ValueError("%s: %s" % (key, "missing" if need and not v else "must be text of at most %d characters" % most))
        return v.strip()
    if not isinstance(p, dict) or not re.fullmatch(r"[a-z][a-z0-9-]{1,30}", pid):
        raise ValueError("the file name must be lowercase letters, digits and dashes")
    out = {"id": pid, "type": p.get("type"), "title": text("title", 60, True), "about": text("about", 200)}
    if out["type"] == "connect":
        run = p.get("run", "")
        if not isinstance(run, str) or not run.strip() or len(run) > 8000:
            raise ValueError("script: missing, or longer than 8000 characters")
        skip = p.get("skip") or []
        if not isinstance(skip, list) or not all(isinstance(k, str) for k in skip):
            raise ValueError("skip: must be a list of kinds")
        out.update(run=run, note=text("note", 700), skip=skip[:10], home=p.get("home") is True, home_title=text("home_title", 60))
    elif out["type"] == "start":
        image, gpu_image, cmd, env = text("image", 255, True), text("gpu_image", 255), p.get("command") or [], p.get("env") or {}
        if not _PIMAGE.fullmatch(image) or (gpu_image and not _PIMAGE.fullmatch(gpu_image)):
            raise ValueError("image: does not look like a container image name")
        if not isinstance(p.get("port"), int) or not 1 <= p["port"] <= 65535:
            raise ValueError("port: the port the web page is served on, 1 to 65535")
        if not isinstance(cmd, list) or len(cmd) > 30 or not all(isinstance(c, str) and len(c) <= 500 for c in cmd):
            raise ValueError("command: must be a list of words")
        if not isinstance(env, dict) or len(env) > 20 or not all(_ENVNAME.fullmatch(str(k)) and isinstance(v, str) and len(v) <= 500 for k, v in env.items()):
            raise ValueError("env: must be names and text values")
        pw = text("password_env", 60)
        if pw and not _ENVNAME.fullmatch(pw):
            raise ValueError("password_env: not a variable name")
        out.update(image=image, gpu_image=gpu_image, gpu=bool(gpu_image or p.get("gpu") is True), port=p["port"], command=cmd, env=env,
                   password_env=pw, help=text("help", 700), tag=text("tag", 30) or out["title"][:30], name=text("name", 30),
                   placeholder=text("placeholder", 30))
    else:
        raise ValueError('type: must be "connect" or "start"')
    return out


def load_plugins():
    here = os.path.dirname(os.path.abspath(__file__))
    try:   # a cluster is given one bundled file; a checkout has the folder itself
        raw = json.load(open(os.path.join(here, "plugins.json")))
    except (OSError, ValueError):
        raw = read_plugins(os.path.join(here, "plugins"))
    out = {}
    for pid, p in sorted(raw.items() if isinstance(raw, dict) else []):
        try:
            out[pid] = clean_plugin(pid, p)
        except ValueError as e:   # one bad plugin never takes the others, or the dashboard, down
            print("plugin %s skipped: %s" % (pid, e), flush=True)
    return out


PLUGINS = load_plugins()
PLUGINS_PUBLIC = [{k: v for k, v in p.items() if k not in ("run", "command", "env", "password_env", "image", "gpu_image", "port")}
                  for p in PLUGINS.values()]   # what the page needs to draw them


def tunnel_name(pod):
    """What a connect plugin's script gets as $NAME: the work's own name, at most 20 characters."""
    m = re.fullmatch(r"(.+?)-[a-z0-9]{5,10}-[a-z0-9]{5}", pod)
    return re.sub(r"[^a-z0-9-]", "-", (m.group(1) if m else pod))[:20].strip("-") or "workspace"

# What is running inside one container, measured over one second: a line per process with the cores it is using
# now, its memory, how long it has run and its command. Read from /proc, so it needs nothing installed in the image.
INSIDE_SH = r"""# cw-inside
t() { cat /proc/[0-9]*/stat 2>/dev/null; }
{ t | sed 's/^/A /'; sleep 1; t | sed 's/^/B /'; } | awk -v up="$(cut -d' ' -f1 /proc/uptime)" '
{ tag=$1; pid=$2; s=$0; sub(/^.*\) /,"",s); split(s,f," "); k=f[12]+f[13];
  if (tag=="A") a[pid]=k; else if (pid in a) printf "%s\t%s\t%d\t%d\t%.0f\n", pid, f[2], k-a[pid], f[22]*4, up-f[20]/100 }' |
while IFS="$(printf '\t')" read -r pid ppid dt rss el; do
  c=$(tr '\0\n' '  ' < /proc/$pid/cmdline 2>/dev/null | cut -c1-300)
  [ -n "$c" ] && printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$pid" "$ppid" "$dt" "$rss" "$el" "$c"
done
"""


def kube_run(token, ns, pod, script, wait=12):
    """Run a short script in a container and return (what it printed, error message or None)."""
    q = urllib.parse.urlencode([("command", "sh"), ("command", "-c"), ("command", script), ("stdout", "true"), ("stderr", "true")])
    ks, status, rest = kube_stream(token, "/api/v1/namespaces/%s/pods/%s/exec?%s" % (ns, pod, q), upgrade=True)
    try:
        if status != 101:
            return "", {404: "That container is gone.", 403: "The cluster does not allow looking inside this one."}.get(
                status, "It is not running, so there is nothing to look at." if status == 400 else "The cluster refused (%d)." % status)
        ks.settimeout(wait)
        buf, out, data, first = WSBuf(rest), [], b"", True
        while True:
            for op, msg in buf.feed(data):
                if op == 8:
                    return b"".join(out).decode("utf-8", "replace"), None
                if op == 9:
                    ks.sendall(ws_frame(10, msg, mask=True))
                elif op in (1, 2) and msg and msg[0] == 1:
                    out.append(msg[1:])
                elif op in (1, 2) and msg and msg[0] == 3 and b"executable file not found" in msg:
                    return "", "This image has no shell, so its processes cannot be listed."
            data = ks.recv(65536)
            if not data:
                return b"".join(out).decode("utf-8", "replace"), None
    except (OSError, ValueError):
        return "", "It did not answer in time. Try again."
    finally:
        try:
            ks.close()
        except OSError:
            pass


def inside(token, ns, pod):
    """The processes in one container: ([{pid, cpu, mem, age, cmd}], error message or None)."""
    text, err = kube_run(token, ns, pod, INSIDE_SH)
    if err:
        return [], err
    rows, own = [], set()
    for line in text.splitlines():
        part = line.split("\t", 5)
        if len(part) == 6 and part[0].isdigit():
            rows.append(part)
            if "cw-inside" in part[5]:
                own.add(part[0])
    out = []
    # the SSH plumbing is not their work either: the server that listens inside the container and the relay per connection
    plumbing = {r[0] for r in rows if "/dev/tcp/127.0.0.1/22022" in r[5] or ".cw-sshd.conf" in r[5]}
    for pid, ppid, dt, rss, el, cmd in rows:
        if pid in own or ppid in own or pid in plumbing or (ppid in plumbing and cmd.strip() == "cat") or cmd.startswith("sshd: "):
            continue
        if pid == "1" or (ppid == "1" and cmd.strip() == "sleep 86400"):   # the container's own start command, idling
            continue
        try:
            out.append({"pid": int(pid), "cpu": round(int(dt) / 100, 2), "mem": int(rss) * 1024, "age": max(0, int(float(el))), "cmd": cmd.strip()[:300]})
        except ValueError:
            continue
    out.sort(key=lambda r: (-r["cpu"], -r["mem"]))
    return out[:200], None


# ---------------------------------------------------------------- ssh
# SSH without opening a port: the person's laptop talks to this dashboard over its ordinary web address, and the
# dashboard passes the bytes to an SSH server inside their own container. So `ssh`, `scp` and VS Code's Remote-SSH
# work from anywhere, the person is only ever inside their own container (counted and limited like the rest of
# their work), and an admin can switch it off for one person at once.
# Two locks: the laptop's access key (who they are, checked here) and their SSH key (checked inside the container).
SSH_ALIAS = os.environ.get("SSH_ALIAS", "") or re.sub(r"[^a-z0-9]+", "-", CLUSTER_NAME.lower()).strip("-") or "cluster"
_PUBKEY = re.compile(r"(ssh-ed25519|ssh-rsa|ecdsa-sha2-nistp(?:256|384|521)) ([A-Za-z0-9+/]{60,1100}={0,2})(?: .*)?")

# Runs inside the container for every connection. Its real output is the SSH conversation, so everything it has to
# say itself goes to the other channel, which the laptop's helper prints as a message.
SSHD_SH = r"""exec 3>&1 1>&2
U="$CW_USER"
[ "$(id -u)" = 0 ] || { echo "This container does not run as root, so SSH cannot be set up in it. Use your home base instead."; exit 1; }
find_sshd() { S=$(command -v sshd 2>/dev/null); [ -n "$S" ] || S=/usr/sbin/sshd; [ -x "$S" ]; }
if ! find_sshd; then
  echo "Setting up SSH in this container. This happens once per start and takes up to a minute..."
  i=0
  while ! find_sshd && [ $i -lt 30 ]; do
    if command -v apt-get >/dev/null 2>&1; then (apt-get update -qq; DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends openssh-server) </dev/null >/dev/null 2>&1
    elif command -v apk >/dev/null 2>&1; then apk add --no-cache openssh </dev/null >/dev/null 2>&1
    elif command -v dnf >/dev/null 2>&1; then dnf install -y -q openssh-server </dev/null >/dev/null 2>&1
    elif command -v yum >/dev/null 2>&1; then yum install -y -q openssh-server </dev/null >/dev/null 2>&1
    else echo "This image has no package installer, so SSH cannot be set up in it. Use your home base instead."; exit 1; fi
    find_sshd || sleep 4
    i=$((i+1))
  done
  find_sshd || { echo "SSH could not be installed in this container (no internet from it, or an unusual image)."; exit 1; }
fi
# The program can be on disk a few seconds before its package has finished installing: wait for the account it runs under.
i=0; while ! grep -q "^sshd:" /etc/passwd && [ $i -lt 60 ]; do sleep 1; i=$((i+1)); done
H=/root; D=/tmp/.cw-ssh
if [ -d /data ] && [ -w /data ]; then H=/data; D=/data/.cw-ssh; fi
mkdir -p "$D" /run/sshd /var/empty 2>/dev/null; chmod 700 "$D"
[ -f "$D/host_key" ] || ssh-keygen -q -t ed25519 -N "" -f "$D/host_key" >/dev/null 2>&1
chmod 600 "$D/host_key" 2>/dev/null
SH=/bin/sh; [ -x /bin/bash ] && SH=/bin/bash
# Their own name comes first for this account, so the prompt and whoami show it rather than "root".
grep -q "^$U:" /etc/passwd || { { echo "$U:*:0:0:$U:$H:$SH"; cat /etc/passwd; } > /etc/passwd.cw && cat /etc/passwd.cw > /etc/passwd; rm -f /etc/passwd.cw; }
printf '%s\n' "$CW_KEYS" > "$D/keys.$$" && chmod 600 "$D/keys.$$" && mv "$D/keys.$$" "$D/keys"
E=$(env | grep -E '^[A-Za-z_][A-Za-z0-9_]*=[^"]*$' | grep -v -E '^(HOME|USER|LOGNAME|PWD|OLDPWD|SHLVL|SHELL|TERM|MAIL|_|CW_[A-Z]*)=' | sed 's/.*/"&"/' | tr '\n' ' ')
P=22022; C=/tmp/.cw-sshd
conf() {
  echo "Port $P"; echo "ListenAddress 127.0.0.1"; echo "PidFile $C.pid"
  echo "HostKey $D/host_key"; echo "AuthorizedKeysFile $D/keys"; echo "PubkeyAuthentication yes"; echo "PasswordAuthentication no"
  echo "PermitRootLogin prohibit-password"; echo "StrictModes no"; echo "AllowUsers $U"; echo "PrintMotd no"
  echo "Subsystem sftp internal-sftp"; echo "AcceptEnv LANG LC_*"
  echo "ClientAliveInterval 20"; echo "ClientAliveCountMax 3"   # a laptop that vanished is let go after a minute
  [ "$1" = full ] && { echo "UsePAM no"; echo "KbdInteractiveAuthentication no"; [ -n "$E" ] && echo "SetEnv $E"; }
  return 0
}
# The SSH server listens only inside this container, on its own loopback address; nothing outside can reach it.
if ! { [ -f "$C.pid" ] && kill -0 "$(cat "$C.pid")" 2>/dev/null; }; then
  conf full > "$C.conf.$$"
  "$S" -t -f "$C.conf.$$" >/dev/null 2>&1 || conf > "$C.conf.$$"
  mv "$C.conf.$$" "$C.conf"
  "$S" -f "$C.conf" -E "$C.log" </dev/null >/dev/null 2>&1
fi
if command -v bash >/dev/null 2>&1; then
  exec bash -c 'i=0; until exec 4<>/dev/tcp/127.0.0.1/'$P'; do i=$((i+1)); [ $i -gt 25 ] && break; sleep 0.2; done 2>/dev/null
[ $i -gt 25 ] && { echo "The SSH server in this container did not start. Try once more; if it keeps happening, tell an admin." >&2; exit 1; }
cat <&0 >&4 2>/dev/null & W=$!
cat <&4 >&3 2>/dev/null & R=$!
wait -n; kill $W $R 2>/dev/null; wait; exit 0'
elif command -v nc >/dev/null 2>&1; then
  sleep 1; exec nc 127.0.0.1 $P >&3
else
  echo "This image has neither bash nor nc, so SSH cannot be carried into it. Use your home base instead."; exit 1
fi
"""

# What runs on the laptop as ssh's ProxyCommand. Standard library only, so there is nothing to install.
SSH_PROXY_PY = r'''#!/usr/bin/env python3
"""cluster-watch SSH helper: carries one SSH connection to your own container through the dashboard's web address.
ssh runs it for you (it is the ProxyCommand in ~/.ssh/config); you never need to start it yourself."""
import base64, json, os, socket, ssl, struct, sys, threading, time, urllib.parse


def fail(text):
    sys.stderr.write("cluster-watch: %s\n" % text)
    sys.stderr.flush()
    os._exit(1)


def connect(u):
    port = u.port or (443 if u.scheme == "https" else 80)
    def raw():
        return socket.create_connection((u.hostname, port), timeout=30)
    if u.scheme != "https":
        return raw()
    last = None
    for ca in (None, "/etc/ssl/cert.pem", "certifi"):
        try:
            if ca == "certifi":
                import certifi
                ca = certifi.where()
            ctx = ssl.create_default_context(cafile=ca)
            return ctx.wrap_socket(raw(), server_hostname=u.hostname)
        except (ssl.SSLCertVerificationError, ImportError, FileNotFoundError) as e:
            last = e
    fail("this Python cannot check the dashboard's certificate (%s). On a Mac, run 'Install Certificates.command' "
         "from the Python folder in Applications, or use /usr/bin/python3." % last)


def main():
    if len(sys.argv) < 5:
        fail("this is run by ssh, not by hand. Use: ssh <cluster name>")
    url, cid, alias, host = sys.argv[1:5]
    here = os.path.dirname(os.path.abspath(__file__))
    try:
        with open(os.path.join(here, "cluster-watch-%s.key" % cid)) as f:
            key = f.read().strip()
    except OSError:
        fail("this laptop is not set up yet. Run the set-up command shown on the dashboard.")
    name = host[:-len(alias) - 1] if host.endswith("." + alias) else ""
    u = urllib.parse.urlsplit(url)
    try:
        s = connect(u)
    except OSError as e:
        fail("could not reach %s (%s). Check your internet connection." % (u.hostname, e))
    s.sendall(("GET /ws/ssh?host=%s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
               "Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\nAuthorization: Bearer %s\r\n"
               "User-Agent: cluster-watch-ssh/1\r\n\r\n" % (urllib.parse.quote(name), u.netloc,
                                                         base64.b64encode(os.urandom(16)).decode(), key)).encode())
    buf = b""
    while b"\r\n\r\n" not in buf:
        d = s.recv(4096)
        if not d:
            fail("the dashboard closed the connection.")
        buf += d
    head, _, buf = buf.partition(b"\r\n\r\n")
    if b" 101" not in head.split(b"\r\n")[0]:
        s.settimeout(3)
        try:
            buf += s.recv(4096)
        except OSError:
            pass
        try:
            why = json.loads(buf[buf.index(b"{"):].decode("utf-8", "replace"))["error"]
        except Exception:
            why = "the dashboard refused (%s)." % head.split(b"\r\n")[0].decode("ascii", "replace")
        fail(why)
    s.settimeout(None)
    if os.name == "nt":
        import msvcrt
        msvcrt.setmode(0, os.O_BINARY)
        msvcrt.setmode(1, os.O_BINARY)
    lock = threading.Lock()

    def send(op, data=b""):
        n, mask = len(data), os.urandom(4)
        if n < 126:
            head = bytes([0x80 | op, 0x80 | n])
        elif n < 65536:
            head = bytes([0x80 | op, 0x80 | 126]) + struct.pack(">H", n)
        else:
            head = bytes([0x80 | op, 0x80 | 127]) + struct.pack(">Q", n)
        if n:
            m = (mask * (n // 4 + 1))[:n]
            data = (int.from_bytes(data, "big") ^ int.from_bytes(m, "big")).to_bytes(n, "big")
        with lock:
            s.sendall(head + mask + data)

    def keys():
        try:
            while True:
                d = os.read(0, 32768)
                if not d:
                    break
                send(2, d)
        except OSError:
            pass
        os._exit(0)

    def alive():
        while True:
            time.sleep(25)
            try:
                send(9)
            except OSError:
                os._exit(0)

    threading.Thread(target=keys, daemon=True).start()
    threading.Thread(target=alive, daemon=True).start()
    while True:
        while True:   # one whole frame
            n, need = len(buf), 2
            if n >= 2:
                ln = buf[1] & 127
                need = 2 + (2 if ln == 126 else 8 if ln == 127 else 0)
                if n >= need:
                    size = ln if ln < 126 else int.from_bytes(buf[2:need], "big")
                    if n >= need + size:
                        break
            try:
                d = s.recv(65536)
            except OSError:
                d = b""
            if not d:
                os._exit(0)
            buf += d
        op, msg, buf = buf[0] & 15, buf[need:need + size], buf[need + size:]
        if op in (0, 2):
            while msg:
                msg = msg[os.write(1, msg):]
        elif op == 1:
            sys.stderr.write("cluster-watch: %s\n" % msg.decode("utf-8", "replace").strip())
            sys.stderr.flush()
        elif op == 9:
            send(10, msg)
        elif op == 8:
            os._exit(0)


main()
'''

# What a person runs once on each laptop: `curl -fsSL <dashboard>/ssh/setup | python3 - <their access key>`.
SSH_SETUP_PY = r'''"""Sets this laptop up to reach your own container on the cluster with plain `ssh`. Safe to run again."""
import json, os, subprocess, sys, urllib.error, urllib.request

URL, CID, ALIAS = "__URL__", "__CID__", "__ALIAS__"
PROXY = __PROXY__


def main():
    if len(sys.argv) < 2 or not sys.argv[1].startswith("cw1."):
        sys.exit("Copy the whole set-up command from the dashboard: it ends with your access key.")
    key = sys.argv[1].strip()
    d = os.path.join(os.path.expanduser("~"), ".ssh")
    os.makedirs(d, mode=0o700, exist_ok=True)
    ident = os.path.join(d, "cluster-watch_ed25519")
    if not os.path.exists(ident):
        try:
            subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "cluster-watch", "-f", ident], check=True)
        except (OSError, subprocess.CalledProcessError):
            sys.exit("ssh-keygen was not found or failed. Install OpenSSH (on Windows: Settings > Optional features > OpenSSH Client) and run this again.")
    with open(ident + ".pub") as f:
        pub = f.read().strip()
    req = urllib.request.Request(URL + "/api/ssh/key", json.dumps({"pub": pub}).encode(),
                                 {"Content-Type": "application/json", "Authorization": "Bearer " + key,
                                  "User-Agent": "cluster-watch-ssh/1"})
    try:
        ctx = None
        try:
            got = json.load(urllib.request.urlopen(req, timeout=30))
        except urllib.error.URLError as e:
            if "CERTIFICATE_VERIFY_FAILED" not in str(e) or not os.path.exists("/etc/ssl/cert.pem"):
                raise
            import ssl
            ctx = ssl.create_default_context(cafile="/etc/ssl/cert.pem")
            got = json.load(urllib.request.urlopen(req, timeout=30, context=ctx))
    except urllib.error.HTTPError as e:
        try:
            why = json.load(e)["error"]
        except Exception:
            why = "the dashboard refused (%d)." % e.code
        sys.exit("Not set up: " + why)
    except Exception as e:
        sys.exit("Not set up: could not reach %s (%s)." % (URL, e))
    for name, text in (("cluster-watch-%s.key" % CID, key + "\n"), ("cluster-watch-proxy.py", PROXY)):
        path = os.path.join(d, name)
        with open(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
            f.write(text)
    proxy = os.path.join(d, "cluster-watch-proxy.py")
    start, end = "# >>> cluster-watch %s (written by the dashboard's set-up command)" % CID, "# <<< cluster-watch %s" % CID
    block = "\n".join([start, "Host %s *.%s" % (ALIAS, ALIAS), "  User %s" % got["user"], '  IdentityFile "%s"' % ident,
                       "  IdentitiesOnly yes", '  ProxyCommand "%s" "%s" %s %s %s %%n' % (sys.executable or "python3", proxy, URL, CID, ALIAS),
                       "  ServerAliveInterval 30", "  StrictHostKeyChecking no", "  UserKnownHostsFile /dev/null", "  LogLevel ERROR", end, ""])
    conf = os.path.join(d, "config")
    old = ""
    if os.path.exists(conf):
        with open(conf) as f:
            old = f.read()
    if start in old and end in old:
        old = old[:old.index(start)] + old[old.index(end) + len(end):].lstrip("\n")
    with open(os.open(conf, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
        f.write(block + ("\n" + old if old.strip() else ""))
    print("Done. From now on:\n\n    ssh %s\n\nopens your own container on %s. In VS Code, Remote-SSH lists it as \"%s\"." % (ALIAS, got.get("cluster", ALIAS), ALIAS))


main()
'''


class SshAccess:
    def __init__(self, path):
        self.path = path
        self.lock, self.live = threading.Lock(), collections.defaultdict(set)   # open connections, so access can be cut at once
        db = sqlite3.connect(path, timeout=10)
        db.execute("CREATE TABLE IF NOT EXISTS ssh(email TEXT PRIMARY KEY, ver INTEGER DEFAULT 1, pubkeys TEXT DEFAULT '', "
                   "off INTEGER DEFAULT 0, used INTEGER DEFAULT 0)")
        db.commit()
        db.close()

    def _row(self, email):
        db = sqlite3.connect(self.path, timeout=10)
        row = db.execute("SELECT ver, pubkeys, off, used FROM ssh WHERE email=?", (email,)).fetchone()
        db.close()
        return row or (1, "", 0, 0)

    def _put(self, email, **cols):
        db = sqlite3.connect(self.path, timeout=10)
        with db:
            db.execute("INSERT OR IGNORE INTO ssh(email) VALUES(?)", (email,))
            db.execute("UPDATE ssh SET %s WHERE email=?" % ",".join(k + "=?" for k in cols), list(cols.values()) + [email])
        db.close()

    def key(self, email):
        """This person's access key for their laptops. The same every time, until they or an admin make a new one."""
        return "cw1.%s.%s" % (base64.urlsafe_b64encode(email.encode()).decode().rstrip("="),
                              AUTH._sign("ssh|%s|%d" % (email, self._row(email)[0]))[:40])

    def who(self, key):
        """(e-mail address, None) for a valid access key, or (None, why not)."""
        try:
            tag, raw, _sig = key.split(".")
            email = base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4)).decode()
        except Exception:
            return None, "That access key is not valid. Copy the set-up command from the dashboard again."
        if tag != "cw1" or not AUTH.allowed(email) or not hmac.compare_digest(key, self.key(email)):
            return None, "That access key is no longer valid. Run the set-up command from the dashboard again."
        if self._row(email)[2]:
            return None, "An admin has switched SSH off for your account."
        return email, None

    @staticmethod
    def user(ns):
        """The name they sign in with inside the container: their namespace's name."""
        u = re.sub(r"[^a-z0-9_-]", "", ns[2:] if ns.startswith("s-") else ns)[:30].strip("-")
        return u if u and u != "root" and not u[0].isdigit() else "student"

    def add_key(self, email, pub, ip):
        """Remember a laptop's SSH key. Returns an error message, or None."""
        m = _PUBKEY.fullmatch(" ".join(str(pub).split()))
        if not m:
            return "That is not an SSH public key."
        line, have = "%s %s" % (m.group(1), m.group(2)), [k for k in self._row(email)[1].split("\n") if k]
        if line not in have:
            self._put(email, pubkeys="\n".join((have + [line])[-5:]))   # the five laptops set up most recently
            AUTH.log(email, "set up SSH on a laptop", "%d key%s on record" % (min(5, len(have) + 1), "" if not have else "s"), ip)
        return None

    def keys(self, email):
        return self._row(email)[1]

    def touch(self, email):
        self._put(email, used=int(time.time()))

    def opened(self, email, sock, on=True):
        with self.lock:
            (self.live[email].add if on else self.live[email].discard)(sock)

    def cut(self, email):
        """End every SSH connection this person has open through this dashboard."""
        with self.lock:
            socks = list(self.live.get(email, ()))
        for sock in socks:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def reset(self, email, ip):
        self._put(email, ver=self._row(email)[0] + 1, pubkeys="")
        self.cut(email)
        AUTH.log(email, "made a new SSH access key", "laptops set up before are cut off", ip)

    def switch(self, email, on, by, ip):
        self._put(email, off=0 if on else 1)
        if not on:
            self.cut(email)
        AUTH.log(by, "admin: SSH switched " + ("on" if on else "off"), email, ip)
        AUTH.log(email, "an admin switched your SSH " + ("on" if on else "off"), "by " + by, ip)

    def info(self, email, ns, secret=True):
        ver, pubkeys, off, used = self._row(email)
        out = {"alias": SSH_ALIAS, "user": self.user(ns), "on": not off, "laptops": len([k for k in pubkeys.split("\n") if k]), "used": used}
        if secret and not off and PUBLIC_URL:
            out["setup"] = "curl -fsSL %s/ssh/setup | python3 - %s" % (PUBLIC_URL, self.key(email))
        return out


SSH = SshAccess(STORE.path)

# ---------------------------------------------------------------- http


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "cluster-watch"

    def log_message(self, fmt, *args):
        pass

    def _send(self, code, body, ctype="application/json", gz=None, extra=()):
        if gz is not None and "gzip" in self.headers.get("Accept-Encoding", ""):
            body = gz
            extra = tuple(extra) + (("Content-Encoding", "gzip"),)
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        for k, v in extra:
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code, obj, extra=()):
        raw = json.dumps(obj, separators=(",", ":")).encode()
        self._send(code, raw, gz=gzip.compress(raw, 5) if len(raw) > 2000 else None, extra=extra)

    def _ip(self):
        return (self.headers.get("CF-Connecting-IP") or self.headers.get("X-Forwarded-For", "").split(",")[0].strip()
                or self.client_address[0])

    def _who(self):
        """Signed-in e-mail address, or None."""
        for part in self.headers.get("Cookie", "").split(";"):
            k, _, v = part.strip().partition("=")
            if k == "cw_session":
                return AUTH.read_session(v)
        return None

    def _https(self):
        """Whether this request reached us over HTTPS. Behind Cloudflare it always does. A bare campus address such as
        http://10.7.27.226:30080 is plain HTTP, and a browser would silently drop a Secure cookie there."""
        if self.headers.get("X-Forwarded-Proto", "") == "https" or "https" in self.headers.get("CF-Visitor", ""):
            return True
        host = self.headers.get("Host", "").rsplit(":", 1)[0].strip("[]")
        if re.fullmatch(r"[0-9.]+|[0-9a-fA-F:]+", host or "x"):
            return False
        return os.environ.get("PUBLIC_HTTPS") == "1"

    def _cookie(self, value, max_age):
        secure = "; Secure" if self._https() else ""
        return ("Set-Cookie", "cw_session=%s; Path=/; HttpOnly; SameSite=Strict; Max-Age=%d%s" % (value, max_age, secure))

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/healthz":
            stale = time.time() - COLLECTOR.last_ok > max(90, POLL_SECONDS * 6)
            return self._json(503 if stale else 200, {"ok": not stale, "error": COLLECTOR.error})
        if path in ("/", "/index.html"):
            with open(os.path.join(HERE, "static", "index.html"), "rb") as f:
                return self._send(200, f.read(), "text/html; charset=utf-8", extra=(
                    ("Content-Security-Policy",
                     "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; img-src data:; "
                     "connect-src 'self' wss://%s ws://%s%s" % ((re.sub(r"[^A-Za-z0-9.:\[\]-]", "", self.headers.get("Host", "")) or "localhost",) * 2 + (
                         "".join(" " + re.sub(r"^http", "ws", c["url"]) for c in PEERCACHE.list()
                                 if not c["self"] and re.fullmatch(r"https?://[A-Za-z0-9.:-]+", c.get("url") or "")),))),))
        if GITHUB_CALLBACK and path == urllib.parse.urlsplit(GITHUB_CALLBACK).path:
            # GitHub sends people back here, possibly on another site's hostname where nobody is signed in.
            # Nothing is decided here: the code is handed to the dashboard's own page, which knows who is signed in.
            qs = urllib.parse.parse_qs(self.path.partition("?")[2])
            code, state = qs.get("code", [""])[0], qs.get("state", [""])[0]
            ok = re.fullmatch(r"[A-Za-z0-9_-]{1,100}", code) and re.fullmatch(r"[A-Za-z0-9_.-]{1,400}", state)
            self.send_response(302)
            self.send_header("Location", PUBLIC_URL.rstrip("/") + "/#gh=" + (code + "~" + state if ok else "denied"))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if path == "/api/login/github":  # sign in with a GitHub account connected earlier
            if not GITHUB.web_on():
                return self._json(404, {"error": "not found"})
            url, nonce = GITHUB.login_start()
            self.send_response(302)
            self.send_header("Location", url)
            self.send_header("Set-Cookie", "cw_gh=%s; Path=/; HttpOnly; SameSite=Lax; Max-Age=600%s" % (nonce, "; Secure" if self._https() else ""))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if path in ("/ws/term", "/ws/logs", "/ws/plug"):
            return self._ws(path)
        if path == "/ws/ssh":
            return self._ssh()
        if path == "/ssh/setup":   # the set-up script itself holds no secret: the access key is typed after it
            base = PUBLIC_URL or "https://" + re.sub(r"[^A-Za-z0-9.:\[\]-]", "", self.headers.get("Host", ""))
            text = SSH_SETUP_PY.replace("__URL__", base).replace("__CID__", CLUSTER_ID).replace("__ALIAS__", SSH_ALIAS).replace("__PROXY__", repr(SSH_PROXY_PY))
            return self._send(200, text.encode(), "text/x-python; charset=utf-8", extra=(("Cache-Control", "no-store"),))
        if path == "/guide":
            self.send_response(301)
            self.send_header("Location", "/guide/")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if path.startswith("/guide/"):
            name = re.sub(r"\.md$", "", path[7:])
            page = guide_html(name) if re.fullmatch(r"[A-Za-z0-9_-]*", name) else None
            if page is None:
                return self._send(404, b"No such page. <a href='/guide/'>Back to the guide</a>", "text/html; charset=utf-8")
            return self._send(200, page, "text/html; charset=utf-8", gz=gzip.compress(page, 6), extra=(
                ("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; img-src data:"),))
        if path.startswith("/static/"):
            name = path[8:]
            got = static_file(name) if name in STATIC else None
            if not got:
                return self._json(404, {"error": "not found"})
            return self._send(200, got[0], STATIC[name] + "; charset=utf-8", gz=got[1])
        if not path.startswith("/api/"):
            return self._json(404, {"error": "not found"})
        if path == "/api/peer":
            # Another dashboard reading this cluster's snapshot. Authed by the shared token, not a user.
            auth = self.headers.get("Authorization", "")
            if not PEER_TOKEN or not hmac.compare_digest(auth, "Bearer " + PEER_TOKEN):
                return self._json(401, {"error": "peer token required"})
            with COLLECTOR.lock:
                raw, gz = COLLECTOR.admin
            return self._send(200, raw, gz=gz)
        email = self._who()
        if not email:
            return self._json(401, {"error": "sign in", "cluster_name": CLUSTER_NAME,
                                    "domains": sorted(ALLOWED_DOMAINS), "github": GITHUB.web_on()})
        admin = email in ADMIN_EMAILS
        mine = AUTH.buckets_of(email)
        if path == "/api/state":
            AUTH.touch(email)
            name = AUTH.name_of(email)
            gh = next((p["github"] for p in AUTH.people()["people"] if p["email"] == email), "")
            me = {"email": email, "admin": admin, "buckets": sorted(mine), "name": name, "github": gh,
                  "github_on": bool(GITHUB_CLIENT_ID), "github_required": GITHUB.web_on() and not admin}
            clusters = PEERCACHE.list()
            if not name:  # the same person keeps the same name on every cluster: take it over if they have one elsewhere
                theirs = FED.name_elsewhere(email)
                if theirs and not AUTH.set_name(email, theirs, "carried over"):
                    name = theirs
                    me["name"] = name
            if not name and (admin or not GITHUB.web_on()):  # nobody is asked to invent a name
                if not AUTH.auto_name(email, "from the address"):
                    name = AUTH.name_of(email)
                    me["name"] = name
            if name and admin and PROVISION == "live" and not PROV.has_account(email):
                PROV.ensure(email)  # admins who signed up before they were given a namespace of their own
            if not name:  # only GitHub is missing: the page asks for that, nothing else
                return self._json(200, {"ready": True, "needs_name": True, "cluster_name": CLUSTER_NAME,
                                        "cluster_id": CLUSTER_ID, "clusters": clusters, "me": me})
            want = urllib.parse.parse_qs(self.path.partition("?")[2]).get("cluster", [""])[0]

            def peer_view(cid):
                """What this person may see of a peer, from the last readings we hold (fresh or not), or None."""
                pc = PEERCACHE.get(cid)
                if not pc or not pc.get("snapshot") or not pc["snapshot"].get("ready"):
                    return None
                snap = pc["snapshot"]
                if admin:  # admins see the peer in full
                    return dict(snap)
                # members see only cluster totals + nodes of a peer, never other people's bucket names...
                keep = {k: snap[k] for k in ("ready", "ts", "cluster_name", "cluster_id", "cluster", "nodes",
                                             "window", "poll", "busy_hours") if k in snap}
                # ...except their own: a person has the same name on every cluster, so their namespace's bucket there is theirs
                own = [b for b in snap.get("buckets", []) if name and b.get("kind") == "user" and b.get("id") == name]
                rest = {"cpu": 0.0, "mem": 0, "platform_cpu": 0.0, "platform_mem": 0}
                for b in snap.get("buckets", []):
                    if b not in own:
                        pre = "platform_" if b.get("kind") == "platform" else ""
                        rest[pre + "cpu"] += b.get("cpu") or 0.0
                        rest[pre + "mem"] += b.get("mem") or 0
                return dict(keep, buckets=own, rest=rest, emails={b["id"]: [email] for b in own})

            def own_view():
                with COLLECTOR.lock:
                    pub, adm = COLLECTOR.pub_obj, COLLECTOR.adm_obj
                if not pub.get("ready"):
                    return dict(pub)
                if admin:
                    return dict(adm, emails=AUTH.bucket_emails())
                own = [b for b in adm["buckets"] if b["id"] in mine]
                rest = {"cpu": 0.0, "mem": 0, "platform_cpu": 0.0, "platform_mem": 0}
                for b in pub["buckets"]:
                    if b["id"] not in mine:
                        pre = "platform_" if b["kind"] == "platform" else ""
                        rest[pre + "cpu"] += b["cpu"]
                        rest[pre + "mem"] += b["mem"]
                return dict(pub, buckets=own, rest=rest, emails={b["id"]: [email] for b in own})

            if want == "all" and len(clusters) > 1:
                parts = [(c, peer_view(c["id"])) for c in clusters if not c["self"]]
                view = own_view()
                if not view.get("ready"):  # this cluster cannot be read: still show the others
                    first = next((v for _, v in parts if v), None)
                    if not first:
                        return self._json(200, dict(view, me=me, clusters=clusters))
                    view = dict(first, cluster={}, nodes=[], buckets=[], emails={}, ts=int(time.time()),
                                rest={"cpu": 0.0, "mem": 0, "platform_cpu": 0.0, "platform_mem": 0})
                return self._json(200, dict(merge_clusters(view, [(c, v) for c, v in parts if v]), me=me, clusters=clusters))
            if want and want not in (CLUSTER_ID, "all"):  # viewing a peer cluster (its own dashboard computed it)
                entry = next((c for c in clusters if c["id"] == want), None)
                view = peer_view(want)
                if not view:
                    return self._json(200, {"ready": False, "cluster_id": want, "clusters": clusters, "me": me,
                                            "peer": True, "peer_down": True, "peer_name": (entry or {}).get("name", want),
                                            "error": (entry or {}).get("reason")})
                return self._json(200, dict(view, me=me, clusters=clusters, peer=True, peer_name=(entry or {}).get("name", want),
                                            peer_age=int(time.time() - PEERCACHE.get(want)["ts"])))
            self._json(200, dict(own_view(), me=me, clusters=clusters))
        elif path == "/api/works":   # every container a bucket has run: the ones running now and the old ones
            bid = urllib.parse.parse_qs(self.path.partition("?")[2]).get("bucket", [""])[0][:120]
            whole = bid == CLUSTER_KEY and admin   # admins: every bucket's containers at once
            if not bid or not (admin or bid in mine):
                return self._json(403, {"error": "Only the owner and admins can open this."})
            owners = AUTH.bucket_emails()
            people = sorted(owners.get(bid, ()))
            with COLLECTOR.lock:
                bkind = next((b.get("kind") for b in COLLECTOR.adm_obj.get("buckets", []) if b["id"] == bid), "")
            ids = {bid}
            if bkind == "user":   # a person's bucket shows everything of theirs: their own space and every project they hold
                for e in people:
                    ids |= AUTH.buckets_of(e)
            if whole:
                db = STORE._open()
                ids = {r[0] for r in db.execute("SELECT DISTINCT bucket FROM works")}
                db.close()
            rows = STORE.works_of(ids)
            for r in rows:
                r["owners"] = sorted(owners.get(r["bucket"], ()))
            db = STORE._open()
            since = db.execute("SELECT MIN(first) FROM works").fetchone()[0]
            db.close()
            self._json(200, {"bucket": bid, "kind": bkind, "people": people, "works": rows, "since": since, "purposes": list(STORE.PURPOSES)})
        elif path == "/api/inside":   # what is running inside one container, for its owner and for admins
            qs = urllib.parse.parse_qs(self.path.partition("?")[2])
            ns, pod = qs.get("ns", [""])[0], qs.get("pod", [""])[0]
            if not re.fullmatch(r"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?", ns) or not re.fullmatch(r"[a-z0-9]([a-z0-9.-]{0,250}[a-z0-9])?", pod):
                return self._json(400, {"error": "bad request"})
            with COLLECTOR.lock:
                owner_b = next((b["id"] for b in COLLECTOR.adm_obj.get("buckets", []) if ns in b.get("namespaces", [])), "")
            if not owner_b or not (admin or owner_b in mine):
                return self._json(403, {"error": "Only the owner and admins can look inside this."})
            tok = None
            try:
                tok = WORK._acc(email, ns)[1]           # their own namespace, or a project an admin gave them
            except PermissionError:
                if admin:   # an admin looking at someone's work: with that person's own access, as the other admin actions do
                    db = PROV._open()
                    row = db.execute("SELECT email FROM accounts WHERE namespace=? AND status='active'", (ns,)).fetchone()
                    db.close()
                    try:
                        tok = WORK._acc(row["email"])[1] if row else open(os.path.join(SA_DIR, "token")).read().strip()
                    except (PermissionError, OSError):
                        tok = None
            if not tok:
                return self._json(409, {"error": "This container cannot be looked into from the dashboard."})
            try:
                procs, err = inside(tok, ns, pod)
            except Exception as e:
                print("inside %s/%s failed: %s: %s" % (ns, pod, type(e).__name__, e), flush=True)
                procs, err = [], "The cluster could not be reached just now."
            if admin and owner_b not in mine:
                AUTH.log(email, "looked inside a container", "%s/%s" % (ns, pod), self._ip())
            self._json(400 if err else 200, {"procs": procs, "error": err, "ts": int(time.time())})
        elif path == "/api/history":
            qs = urllib.parse.parse_qs(self.path.partition("?")[2])
            rng = qs.get("range", ["24h"])[0]
            bucket = qs.get("bucket", [CLUSTER_KEY])[0][:200]
            if rng not in RANGES:
                return self._json(400, {"error": "unknown range"})
            shared = bucket == CLUSTER_KEY or bucket.startswith("node:")
            owner_b = bucket
            if bucket.startswith("work:"):   # one piece of work: whoever may open its bucket may open it
                with COLLECTOR.lock:
                    owner_b = next((b["id"] for b in COLLECTOR.adm_obj.get("buckets", []) if bucket[5:].split("/")[0] in b.get("namespaces", [])), "")
            if not (admin or shared or owner_b in mine):
                AUTH.log(email, "refused profile", bucket, self._ip())
                return self._json(403, {"error": "Only the owner and admins can open this profile."})
            if not shared and qs.get("open", [""])[0] == "1" and not bucket.startswith("work:"):
                AUTH.log(email, "opened profile", bucket, self._ip())
            data = STORE.query(bucket, rng)
            if not admin:
                data["top"] = []  # the usage ranking names everyone; admins only
            self._json(200, data)
        elif path == "/api/admin/people":
            if not admin:
                return self._json(403, {"error": "admins only"})
            if urllib.parse.parse_qs(self.path.partition("?")[2]).get("format", [""])[0] == "csv":
                esc_ = lambda v: '"%s"' % str(v).replace('"', '""')
                lines = ["source,name,email,institute,github,github_id,rancher_account,namespaces,running_now,last_seen"]
                for p_ in AUTH.people()["people"]:
                    lines.append(",".join(esc_(v) for v in ("dashboard", p_["name"], p_["email"], p_["institute"], p_["github"], p_["github_id"] or "", "",
                                 " ".join([p_["namespace"]] + [o["bucket"] for o in p_["buckets"]]).strip(), "", time.strftime("%Y-%m-%d", time.gmtime(p_["last_seen"])) if p_["last_seen"] else "")))
                for r_ in AUTH.rancher_accounts():
                    if not r_["email"]:
                        lines.append(",".join(esc_(v) for v in ("rancher only (not identified)", r_["shown_as"], "", "", "", r_["github_id"], r_["rancher"], " ".join(r_["owns"]), r_["running"], "")))
                AUTH.log(email, "downloaded who-is-who", "%d rows" % (len(lines) - 1), self._ip())
                return self._send(200, ("\n".join(lines) + "\n").encode(), "text/csv; charset=utf-8",
                                  extra=(("Content-Disposition", 'attachment; filename="%s-who-is-who.csv"' % CLUSTER_NAME.lower()),))
            self._json(200, dict(AUTH.people(), compute=PROV.overview(), names=AUTH.names(), claims=WORK.claims(), rancher=AUTH.rancher_accounts(), rancher_gate=RANCHER_GATE))
        elif path == "/api/admin/grants":   # one person's extra compute: what was granted, until when, and what happened since
            if not admin:
                return self._json(403, {"error": "admins only"})
            who_ = urllib.parse.parse_qs(self.path.partition("?")[2]).get("email", [""])[0].strip().lower()
            if "@" not in who_:
                return self._json(400, {"error": "bad request"})
            self._json(200, PROV.grants(who_))
        elif path == "/api/admin/work":
            if not admin:
                return self._json(403, {"error": "admins only"})
            who = urllib.parse.parse_qs(self.path.partition("?")[2]).get("email", [""])[0].strip().lower()
            try:
                try:
                    out = dict(WORK.overview(who), email=who, person=AUTH.name_of(who))
                except PermissionError:   # linked to projects but not signed up yet: there is still something to show
                    out = {"apps": [], "namespace": "", "email": who, "person": "", "not_signed_up": True}
                if not out.get("namespace"):   # no namespace here yet: they have not signed up on this cluster
                    out["not_signed_up"] = True
                out["buckets"] = WORK.buckets_of(who)
                if out.get("ssh"):
                    out["ssh"].pop("setup", None)   # their access key is theirs alone
            except Exception as e:
                print("admin work view failed: %s: %s" % (type(e).__name__, e), flush=True)
                out = {"error": "Their work could not be read just now."}
            AUTH.log(email, "looked at someone's work", who, self._ip())
            self._json(400 if out.get("error") else 200, out)
        elif path == "/api/me":
            self._json(200, dict(PROV.mine(email), claims=WORK.claims(email)))
        elif path == "/api/me/events":
            qs = urllib.parse.parse_qs(self.path.partition("?")[2])
            cid, name, space = qs.get("cluster", [""])[0], qs.get("name", [""])[0], qs.get("space", [""])[0] or None
            try:
                if cid and cid != CLUSTER_ID:
                    peer = FED.peer(cid)
                    out = FED.call(peer, email, "events", {"name": name, "space": space}) if peer and email not in ADMIN_EMAILS else {"error": "That cluster cannot be used from here."}
                else:
                    out = WORK.events(email, name, space)
            except PermissionError as e:
                out = {"error": str(e)}
            except Exception as e:
                print("events failed: %s: %s" % (type(e).__name__, e), flush=True)
                out = {"error": "That cluster is not answering right now."}
            self._json(400 if out.get("error") else 200, out)
        elif path in ("/api/me/work", "/api/me/stream"):
            qs = urllib.parse.parse_qs(self.path.partition("?")[2])
            cid = qs.get("cluster", [""])[0]
            peer = FED.peer(cid) if cid and cid != CLUSTER_ID else None
            if cid and cid != CLUSTER_ID and not peer:
                return self._json(404, {"error": "unknown cluster"})
            if path == "/api/me/stream":  # where the browser should connect for a terminal or logs on another cluster
                kind, pod = qs.get("kind", [""])[0], qs.get("pod", [""])[0]
                base = next((c.get("url") for c in PEERCACHE.list() if c["id"] == cid and not c["self"]), "") or (peer or {}).get("url", "")
                if not peer or kind not in ("term", "logs", "plug") or not re.fullmatch(r"[a-z0-9]([a-z0-9.-]{0,250}[a-z0-9])?", pod) or email in ADMIN_EMAILS:
                    return self._json(400, {"error": "bad request"})
                return self._json(200, {"url": "%s/ws/%s?pod=%s&ticket=%s" % (
                    re.sub(r"^http", "ws", base.rstrip("/")), kind, pod, urllib.parse.quote(FED.ticket(email, kind, pod)))})
            try:
                if peer:
                    return self._json(200, FED.call(peer, email, "work"))
                return self._json(200, WORK.overview(email))
            except Exception as e:
                print("work list failed: %s: %s" % (type(e).__name__, e), flush=True)
                return self._json(502, {"error": "That cluster is not answering right now."})
        elif path == "/api/me/logs":
            try:
                pod = urllib.parse.parse_qs(self.path.partition("?")[2]).get("pod", [""])[0]
                self._send(200, WORK.logs(email, pod).encode(), "text/plain; charset=utf-8")
            except PermissionError as e:
                self._json(409, {"error": str(e)})
        elif path == "/api/me/kubeconfig":
            text = PROV.kubeconfig(email)
            if text is None:
                return self._json(409, {"error": "Access files are available once namespaces are being created for real."})
            self._send(200, text.encode(), "application/yaml", extra=(("Content-Disposition", 'attachment; filename="nst-kubeconfig.yaml"'),))
        else:
            self._json(404, {"error": "not found"})

    # -- terminals and live logs: the browser talks WebSocket to us, we talk to the cluster as that person

    def _ws_send(self, op, data=b""):
        self.connection.sendall(ws_frame(op, data))

    def _ws(self, path):
        key, qs = self.headers.get("Sec-WebSocket-Key", ""), urllib.parse.parse_qs(self.path.partition("?")[2])
        pod, ticket = qs.get("pod", [""])[0], qs.get("ticket", [""])[0]
        if not re.fullmatch(r"[a-z0-9]([a-z0-9.-]{0,250}[a-z0-9])?", pod):
            return self._json(400, {"error": "Unknown pod."})
        # Browsers always send Origin on a WebSocket; another site must not be able to open a shell with our cookie.
        origin = urllib.parse.urlsplit(self.headers.get("Origin", "")).netloc
        if ticket:  # opened from a peer cluster's page, with a one-minute pass that dashboard signed
            email = FED.read_ticket(ticket, path[4:], pod)
            known = {urllib.parse.urlsplit(c.get("url") or "").netloc for c in PEERCACHE.list() if not c["self"]} | \
                    {urllib.parse.urlsplit(p["url"]).netloc for p in FED.peers()}
            if not email or not origin or origin not in known:
                return self._json(401, {"error": "sign in"})
        else:
            email = self._who()
            if not email:
                return self._json(401, {"error": "sign in"})
            if origin != self.headers.get("Host", ""):
                return self._json(400, {"error": "bad request"})
        if self.headers.get("Upgrade", "").lower() != "websocket" or not key or not origin:
            return self._json(400, {"error": "bad request"})
        try:
            ns, tok = WORK._acc(email, qs.get("space", [""])[0] or None)
        except PermissionError as e:
            return self._json(409, {"error": str(e)})
        if not STREAMS.enter(email):
            return self._json(429, {"error": "Too many terminals and logs open. Close one first."})
        ks = None
        try:
            self.close_connection = True
            self.send_response(101)
            self.send_header("Upgrade", "websocket")
            self.send_header("Connection", "Upgrade")
            self.send_header("Sec-WebSocket-Accept", base64.b64encode(hashlib.sha1(
                (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode())
            self.end_headers()
            term = path in ("/ws/term", "/ws/plug")
            plug = PLUGINS.get(qs.get("plugin", [""])[0]) if path == "/ws/plug" else None
            if path == "/ws/plug" and (not plug or plug["type"] != "connect"):
                self._ws_send(2, b"\r\nThat option is not available on this cluster.\r\n")
                return self._ws_send(8, b"\x03\xe8")
            if term:
                run = "NAME=%s\n%s" % (tunnel_name(pod), plug["run"]) if plug else SHELL
                q = urllib.parse.urlencode([("command", "sh"), ("command", "-c"), ("command", run), ("stdin", "true"),
                                            ("stdout", "true"), ("stderr", "true"), ("tty", "true")])
                ks, status, rest = kube_stream(tok, "/api/v1/namespaces/%s/pods/%s/exec?%s" % (ns, pod, q), upgrade=True)
                AUTH.log(email, "used plugin: " + plug["id"] if plug else "opened terminal", "%s/%s" % (ns, pod), self._ip())
            else:
                ks, status, rest = kube_stream(tok, "/api/v1/namespaces/%s/pods/%s/log?follow=true&tailLines=500" % (ns, pod))
            if status != (101 if term else 200):
                why = {404: "That container is gone.", 403: "The cluster does not allow that.",
                       400: "It is not running, so there is nothing to connect to yet."}.get(status, "The cluster refused (%d)." % status)
                self._ws_send(2, ("\r\n" + why + "\r\n").encode())
                return self._ws_send(8, b"\x03\xe8")
            self._relay(ks, rest, term)
        except (OSError, ValueError) as e:
            print("stream ended: %s: %s" % (type(e).__name__, e), flush=True)
        finally:
            STREAMS.leave(email)
            for sock in (ks, self.connection):
                try:
                    if sock:
                        sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
            if ks:
                ks.close()

    def _ssh_pod(self, email, name, say):
        """The running pod behind one of this person's things, starting their home base first if need be. None: told why."""
        told = ""
        for i in range(240 if name == GPU_NAME else 60):   # a GPU image is several GB the first time on a machine
            try:
                got = WORK.list(email)
            except Exception as e:
                print("ssh: listing failed: %s: %s" % (type(e).__name__, e), flush=True)
                say("The cluster could not be reached just now. Try again in a moment.")
                return None
            app = next((a for a in got["apps"] if a["name"] == name), None)
            pod = next((p for p in got["pods"] if p["app"] == name and p["phase"] == "Running" and not p.get("ending")), None)
            if pod:
                return pod["name"]
            if i == 0:
                if app and app.get("state") in ("finished", "failed"):
                    say("%s has ended, so there is nothing to connect to." % name)
                    return None
                try:
                    off = app and (app.get("paused") or app.get("state") == "stopped")
                    if not app:
                        if name not in (HOME_NAME, GPU_NAME):
                            say("You have nothing called %s. The names are on the dashboard, under Your work." % name)
                            return None
                        err = WORK.deploy(email, {"kind": "home" if name == HOME_NAME else "gpubase"})
                    elif off and name == GPU_NAME and isinstance(WORK._gpu_box(email), str):
                        err = WORK._gpu_box(email)   # no approval any more, or the folder is elsewhere
                    else:
                        err = WORK.act(email, name, "restart") if off else None
                except PermissionError as e:
                    err = str(e)
                if err:
                    say(err)
                    return None
                say("Starting your container. The first time this takes a minute or two...")
            elif app and app.get("problem") and app["problem"] != told:
                told = app["problem"]
                say(told)
            time.sleep(3)
        say("It is taking longer than usual. Look at it on the dashboard, then try again.")
        return None

    def _ssh(self):
        key, qs = self.headers.get("Sec-WebSocket-Key", ""), urllib.parse.parse_qs(self.path.partition("?")[2])
        auth = self.headers.get("Authorization", "")
        email, why = SSH.who(auth[7:].strip()) if auth.startswith("Bearer ") else (None, "Access key missing.")
        if not email:
            return self._json(401, {"error": why})
        name = qs.get("host", [""])[0].strip().lower() or HOME_NAME
        if self.headers.get("Upgrade", "").lower() != "websocket" or not key or not re.fullmatch(r"[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?", name):
            return self._json(400, {"error": "bad request"})
        try:
            ns, tok = WORK._acc(email)
        except PermissionError as e:
            return self._json(409, {"error": str(e)})
        if not STREAMS.enter(email + " ssh"):
            return self._json(429, {"error": "Too many SSH connections open. Close one first."})
        ks = None
        try:
            self.close_connection = True
            self.send_response(101)
            self.send_header("Upgrade", "websocket")
            self.send_header("Connection", "Upgrade")
            self.send_header("Sec-WebSocket-Accept", base64.b64encode(hashlib.sha1(
                (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode())
            self.end_headers()
            say = lambda text: self._ws_send(1, text.encode())
            pod = self._ssh_pod(email, name, say)
            if not pod:
                return self._ws_send(8, b"\x03\xe8")
            run = "CW_USER=%s\nCW_KEYS='%s'\n%s" % (SSH.user(ns), SSH.keys(email), SSHD_SH)
            q = urllib.parse.urlencode([("command", "sh"), ("command", "-c"), ("command", run), ("stdin", "true"),
                                        ("stdout", "true"), ("stderr", "true")])
            ks, status, rest = kube_stream(tok, "/api/v1/namespaces/%s/pods/%s/exec?%s" % (ns, pod, q), upgrade=True)
            AUTH.log(email, "connected by SSH", "%s/%s" % (ns, pod), self._ip())
            SSH.touch(email)
            if status != 101:
                say({404: "That container is gone.", 403: "The cluster does not allow that."}.get(status, "The cluster refused (%d)." % status))
                return self._ws_send(8, b"\x03\xe8")
            SSH.opened(email, self.connection)
            self._relay(ks, rest, True, raw=True)
        except (OSError, ValueError) as e:
            print("ssh ended: %s: %s" % (type(e).__name__, e), flush=True)
        finally:
            SSH.opened(email, self.connection, False)
            STREAMS.leave(email + " ssh")
            for sock in (ks, self.connection):
                try:
                    if sock:
                        sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
            if ks:
                ks.close()

    def _relay(self, ks, rest, term, raw=False):
        """One thread moves bytes both ways until either side closes. Browser frames: binary = keys typed,
        text = {"resize": [columns, rows]} or a keep-alive. To the browser: binary = output."""
        me = self.connection
        browser, kube = WSBuf(), WSBuf(rest if term else b"")
        if rest and not term:
            self._ws_send(2, rest)
        heard = time.time()
        first = True  # frames the cluster sent together with its reply are already in the buffer
        while True:
            ready = [ks] if first or ks.pending() else select.select([me, ks], [], [], 30)[0]
            if time.time() - heard > 120:  # the page sends a keep-alive every 25 s; silence means it is gone
                return
            if ks in ready:
                data = b"" if first else ks.recv(65536)
                if not data and not first:
                    return self._ws_send(8, b"\x03\xe8")
                first = False
                if not term:
                    if data:
                        self._ws_send(2, data)
                    continue
                for op, msg in kube.feed(data):
                    if op == 8:
                        return self._ws_send(8, b"\x03\xe8")
                    if op == 9:
                        ks.sendall(ws_frame(10, msg, mask=True))
                    elif op in (1, 2) and msg:
                        if msg[0] in (1, 2):
                            if raw and msg[0] == 2:   # SSH: what the set-up script says goes as a message, not into the stream
                                if msg[1:].strip():
                                    self._ws_send(1, msg[1:])
                            else:
                                self._ws_send(2, msg[1:])
                        elif msg[0] == 3:  # how the command ended
                            try:
                                st = json.loads(msg[1:])
                            except ValueError:
                                st = {}
                            if st.get("status") == "Failure" and "exit code" not in st.get("message", ""):
                                text = st.get("message", "")
                                if "executable file not found" in text or "no such file" in text:
                                    text = "This image has no shell, so a terminal cannot be opened in it."
                                self._ws_send(1 if raw else 2, ("\r\n" + text[:300] + "\r\n").encode())
            if me in ready:
                data = me.recv(65536)
                if not data:
                    return
                heard = time.time()
                for op, msg in browser.feed(data):
                    if op == 8:
                        return
                    if op == 9:
                        self._ws_send(10, msg)
                    elif op == 2 and term:
                        ks.sendall(ws_frame(2, b"\x00" + msg, mask=True))
                    elif op == 1 and term:
                        try:
                            cols, rows = json.loads(msg).get("resize") or (0, 0)
                            cols, rows = int(cols), int(rows)
                        except (ValueError, TypeError, AttributeError):
                            continue
                        if 2 <= cols <= 500 and 2 <= rows <= 300:
                            ks.sendall(ws_frame(2, b"\x04" + json.dumps({"Width": cols, "Height": rows}).encode(), mask=True))

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path == "/api/peer":  # a peer pushing its live snapshot to us (large body, token-authed)
            if not PEER_TOKEN or not hmac.compare_digest(self.headers.get("Authorization", ""), "Bearer " + PEER_TOKEN):
                return self._json(401, {"error": "peer token required"})
            try:
                ln = int(self.headers.get("Content-Length") or 0)
                if ln > 8_000_000:
                    return self._json(413, {"error": "too large"})
                raw = self.rfile.read(ln)
                if "gzip" in self.headers.get("Content-Encoding", ""):
                    raw = gzip.decompress(raw)
                payload = json.loads(raw)
                PEERCACHE.receive(str(payload["name"])[:60], payload["snapshot"])
            except Exception as e:
                return self._json(400, {"error": "bad push: %s" % e})
            return self._json(200, {"ok": True})
        n = min(int(self.headers.get("Content-Length") or 0), 16384)
        try:
            body = json.loads(self.rfile.read(n) or b"{}") if n else {}
            assert isinstance(body, dict)
        except Exception:
            return self._json(400, {"error": "bad request"})
        if self.headers.get("Content-Type", "").split(";")[0].strip() != "application/json":
            return self._json(415, {"error": "bad request"})  # browsers cannot send this cross-site without CORS
        if path == "/api/peer/do":  # a peer dashboard acting for someone it signed in
            if not PEER_TOKEN or not hmac.compare_digest(self.headers.get("Authorization", ""), "Bearer " + PEER_TOKEN):
                return self._json(401, {"error": "peer token required"})
            try:
                return self._json(200, FED.handle(body))
            except Exception as e:
                print("peer request failed: %s: %s" % (type(e).__name__, e), flush=True)
                return self._json(200, {"ok": False, "error": "%s could not do that just now." % CLUSTER_NAME})
        if path == "/api/ssh/key":   # a laptop's set-up script handing over its SSH key, carrying the person's access key
            auth = self.headers.get("Authorization", "")
            who, why = SSH.who(auth[7:].strip()) if auth.startswith("Bearer ") else (None, "Access key missing.")
            if not who:
                return self._json(401, {"error": why})
            try:
                ns = WORK._acc(who)[0]
            except PermissionError as e:
                return self._json(409, {"error": str(e)})
            err = SSH.add_key(who, body.get("pub", ""), self._ip())
            return self._json(400 if err else 200, {"ok": not err, "error": err, "user": SSH.user(ns), "alias": SSH_ALIAS, "cluster": CLUSTER_NAME})
        fwd = {"/api/me/deploy": "deploy", "/api/me/app": "app", "/api/me/folder": "folder", "/api/me/request": "request", "/api/me/edit": "edit", "/api/me/ssh": "ssh"}.get(path)
        cid = str(body.pop("cluster", "") or "")
        if fwd and cid and cid != CLUSTER_ID:  # the same action, on the other cluster
            who, peer = self._who(), FED.peer(cid)
            if not who:
                return self._json(401, {"error": "sign in"})
            if not peer or who in ADMIN_EMAILS:
                return self._json(400, {"error": "That cluster cannot be used from here."})
            try:
                kind_ = "gpu" if body.get("gpu") else "cpu"
                if fwd == "deploy" and WORK.gpu_state(who)[kind_]["held"]:
                    out = {"error": WORK.ELSEWHERE[kind_] % CLUSTER_NAME}
                else:
                    out = FED.call(peer, who, fwd, body)
            except Exception as e:
                print("forward to %s failed: %s: %s" % (peer["name"], type(e).__name__, e), flush=True)
                out = {"error": "%s is not answering right now. Try again in a moment." % peer["name"]}
            return self._json(400 if out.get("error") else 200, {"ok": not out.get("error"), "error": out.get("error")})
        ip = self._ip()
        email = str(body.get("email", "")).strip().lower()
        if path == "/api/login/request":
            if AUTH.throttled(ip):
                return self._json(429, {"error": "Too many attempts from this network. Try again in a few minutes."})
            if not AUTH.allowed(email):
                where = " or ".join("@" + d for d in sorted(ALLOWED_DOMAINS)) or "an approved address"
                return self._json(403, {"error": "Only %s can sign in here." % where})
            ok, msg = AUTH.request_code(email, ip)
            self._json(200 if ok else 429 if "just sent" in msg else 502, {"ok": ok, "error": None if ok else msg})
        elif path == "/api/login/verify":
            if AUTH.throttled(ip, limit=600):
                return self._json(429, {"error": "Too many attempts from this network. Try again in a few minutes."})
            code = re.sub(r"\D", "", str(body.get("code", "")))[:6]
            if not AUTH.allowed(email):
                return self._json(403, {"error": "That address cannot sign in here."})
            ok, msg = AUTH.verify_code(email, code, ip)
            if not ok:
                return self._json(401, {"error": msg})
            extra, note = [self._cookie(AUTH.make_session(email), SESSION_HOURS * 3600)], None
            raw = next((v for k, _, v in (part.strip().partition("=") for part in self.headers.get("Cookie", "").split(";")) if k == "cw_ghp"), "")
            gh = GITHUB.read_pending(raw) if raw else None
            if gh:  # they came in through GitHub a moment ago: the two are now tied together
                try:
                    note = GITHUB._attach(email, gh[0], gh[1], ip).get("error")
                except Exception as e:
                    print("github attach failed: %s: %s" % (type(e).__name__, e), flush=True)
                    note = "GitHub could not be connected just now. Use Connect GitHub on the next screen."
            if raw:
                extra.append(("Set-Cookie", "cw_ghp=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0"))
            self._json(200, {"ok": True, "github_error": note}, extra=tuple(extra))
        elif path == "/api/login/github/finish":
            if AUTH.throttled(ip, limit=600):
                return self._json(429, {"error": "Too many attempts from this network. Try again in a few minutes."})
            nonce = next((v for k, _, v in (part.strip().partition("=") for part in self.headers.get("Cookie", "").split(";")) if k == "cw_gh"), "")
            try:
                out = GITHUB.login_finish(body.get("code", ""), body.get("state", ""), nonce, ip)
            except Exception as e:
                print("github sign-in failed: %s: %s" % (type(e).__name__, e), flush=True)
                out = {"error": "GitHub could not be reached. Try again in a moment."}
            if out.get("error"):
                return self._json(401, out)
            sec = "; Secure" if self._https() else ""
            if out.get("need_email"):  # GitHub is proven; the browser keeps that for a few minutes while the address is confirmed
                return self._json(200, {"need_email": True, "login": out["login"], "old": out["old"], "stale": out.get("stale", 0)},
                                  extra=(("Set-Cookie", "cw_ghp=%s; Path=/; HttpOnly; SameSite=Strict; Max-Age=900%s" % (out["pending"], sec)),))
            self._json(200, {"ok": True}, extra=(self._cookie(AUTH.make_session(out["email"]), SESSION_HOURS * 3600),))
        elif path == "/api/logout":
            who = self._who()
            if who:
                AUTH.log(who, "signed out", "", ip)
            self._json(200, {"ok": True}, extra=(self._cookie("", 0),))
        elif path == "/api/me/request":
            who = self._who()
            if not who:
                return self._json(401, {"error": "sign in"})
            err = PROV.request(who, body)
            self._json(400 if err else 200, {"ok": not err, "error": err})
        elif path in ("/api/me/github/start", "/api/me/github/poll", "/api/me/github/finish"):
            who = self._who()
            if not who:
                return self._json(401, {"error": "sign in"})
            try:
                out = (GITHUB.start(who) if path.endswith("start") else
                       GITHUB.finish(who, body.get("code", ""), body.get("state", ""), ip) if path.endswith("finish") else GITHUB.poll(who, ip))
            except Exception as e:
                print("github link failed: %s: %s" % (type(e).__name__, e), flush=True)
                out = {"error": "GitHub could not be reached. Try again in a moment."}
            self._json(400 if out.get("error") else 200, out)
        elif path == "/api/me/name":
            who = self._who()
            if not who:
                return self._json(401, {"error": "sign in"})
            err = AUTH.set_name(who, str(body.get("name", "")), ip, need_github=True)
            self._json(400 if err else 200, {"ok": not err, "error": err})
        elif path == "/api/works/purpose":   # the owner or an admin says what a container is: a project, a test, ...
            who = self._who()
            if not who:
                return self._json(401, {"error": "sign in"})
            key, purpose = str(body.get("key", ""))[:200], str(body.get("purpose", ""))
            wb = STORE.work_bucket(key)
            if not wb or purpose not in STORE.PURPOSES + ("",):
                return self._json(400, {"error": "bad request"})
            if who not in ADMIN_EMAILS and who not in AUTH.bucket_emails().get(wb, ()):
                return self._json(403, {"error": "Only the owner and admins can label this."})
            STORE.set_purpose(key, purpose)
            AUTH.log(who, "labelled a container", "%s · %s" % (key[5:], purpose or "no label"), ip)
            self._json(200, {"ok": True})
        elif path == "/api/me/ssh":   # a new access key: every laptop set up before stops working
            who = self._who()
            if not who:
                return self._json(401, {"error": "sign in"})
            if body.get("action") != "reset":
                return self._json(400, {"error": "bad request"})
            SSH.reset(who, ip)
            self._json(200, {"ok": True})
        elif path in ("/api/admin/allowance", "/api/admin/ssh"):
            who = self._who()
            if not who or who not in ADMIN_EMAILS:
                return self._json(403, {"error": "admins only"})
            target, q = str(body.get("email", "")).strip().lower(), None
            try:
                if path.endswith("ssh"):
                    err = None if PROV.has_account(target) else "That person has no namespace here yet."
                    if not err:
                        SSH.switch(target, bool(body.get("on")), who, ip)
                elif body.get("reset"):
                    err, q = PROV.set_allowance(target, None, None, who, ip)
                else:
                    err, q = PROV.set_allowance(target, float(body.get("cpu")), float(body.get("mem_gi")), who, ip)
            except (TypeError, ValueError):
                err = "bad request"
            except Exception as e:
                err = "The cluster refused: %s" % str(e)[:160]
            self._json(400 if err else 200, {"ok": not err, "error": err, "quota": q})
        elif path == "/api/admin/folder":  # an admin giving someone a bigger saved folder
            who = self._who()
            if not who or who not in ADMIN_EMAILS:
                return self._json(403, {"error": "admins only"})
            try:
                err = PROV.set_folder(str(body.get("email", "")).strip().lower(), int(body.get("gi") or 0), who, ip)
            except (TypeError, ValueError):
                err = "bad request"
            except Exception as e:
                err = "The cluster refused: %s" % str(e)[:160]
            self._json(400 if err else 200, {"ok": not err, "error": err})
        elif path == "/api/admin/app":  # an admin stopping, starting, re-running or removing a person's work for them
            who = self._who()
            if not who or who not in ADMIN_EMAILS:
                return self._json(403, {"error": "admins only"})
            target, name, action = str(body.get("email", "")).strip().lower(), str(body.get("name", "")), str(body.get("action", ""))
            try:
                err = WORK.act(target, name, action, str(body.get("space") or "") or None)
            except PermissionError as e:
                err = str(e)
            if not err:
                AUTH.log(who, "admin: %s someone's work" % {"delete": "removed", "restart": "started", "stop": "stopped", "retry": "re-ran", "rollback": "rolled back"}.get(action, action),
                         "%s · %s" % (target, name), ip)
                AUTH.log(target, "an admin %s your work" % {"delete": "removed", "restart": "started", "stop": "stopped", "retry": "ran again", "rollback": "rolled back"}.get(action, action),
                         "%s · by %s" % (name, who), ip)
            self._json(400 if err else 200, {"ok": not err, "error": err})
        elif path in ("/api/me/claim", "/api/admin/claim"):
            who = self._who()
            if not who:
                return self._json(401, {"error": "sign in"})
            try:
                if path == "/api/me/claim":
                    err = WORK.claim(who, body)
                elif who not in ADMIN_EMAILS:
                    return self._json(403, {"error": "admins only"})
                else:
                    err = WORK.decide_claim(int(body.get("id") or 0), bool(body.get("approve")), who, ip)
            except PermissionError as e:
                err = str(e)
            except (TypeError, ValueError):
                err = "bad request"
            self._json(400 if err else 200, {"ok": not err, "error": err})
        elif path == "/api/me/edit":
            who = self._who()
            if not who:
                return self._json(401, {"error": "sign in"})
            try:
                err = WORK.edit(who, body)
            except PermissionError as e:
                err = str(e)
            self._json(400 if err else 200, {"ok": not err, "error": err})
        elif path == "/api/me/move":
            who = self._who()
            if not who:
                return self._json(401, {"error": "sign in"})
            err = FED.move(who, str(body.get("name", "")), str(body.get("from", "") or ""), str(body.get("to", "") or ""))
            self._json(400 if err else 200, {"ok": not err, "error": err})
        elif path in ("/api/me/deploy", "/api/me/app"):
            who = self._who()
            if not who:
                return self._json(401, {"error": "sign in"})
            try:
                if path == "/api/me/deploy":
                    err = WORK.deploy(who, body)
                else:
                    err = WORK.act(who, str(body.get("name", "")), str(body.get("action", "restart")), str(body.get("space") or "") or None)
            except PermissionError as e:
                err = str(e)
            self._json(400 if err else 200, {"ok": not err, "error": err})
        elif path == "/api/me/folder":
            who = self._who()
            if not who:
                return self._json(401, {"error": "sign in"})
            try:
                err = WORK.remove_folder(who) if body.get("action") == "delete" else "bad request"
            except PermissionError as e:
                err = str(e)
            self._json(400 if err else 200, {"ok": not err, "error": err})
        elif path == "/api/me/wake":
            who = self._who()
            if not who:
                return self._json(401, {"error": "sign in"})
            self._json(200, {"ok": PROV.wake(who)})
        elif path == "/api/admin/decide":
            who = self._who()
            if not who or who not in ADMIN_EMAILS:
                return self._json(403, {"error": "admins only"})
            try:
                err = PROV.decide(int(body.get("id")), bool(body.get("approve")), who)
            except (TypeError, ValueError):
                err = "bad request"
            self._json(400 if err else 200, {"ok": not err, "error": err})
        elif path == "/api/admin/link":
            who = self._who()
            if not who or who not in ADMIN_EMAILS:
                return self._json(403, {"error": "admins only"})
            bucket = str(body.get("bucket", "")).strip()[:80]
            if not AUTH.allowed(email) or not bucket:
                return self._json(400, {"error": "Give an institution address and a bucket."})
            AUTH.link(email, bucket, bool(body.get("on", True)), who, ip)
            given = []
            if body.get("on", True):   # linking is migrating: they see it and they run it, now or the moment they sign up
                try:
                    given = WORK.settle(email, who, ip)
                except Exception as e:
                    print("hand-over after link failed: %s: %s" % (type(e).__name__, e), flush=True)
            self._json(200, {"ok": True, "given": given, "signed_up": PROV.has_account(email)})
        else:
            self._json(404, {"error": "not found"})


if __name__ == "__main__":
    if not ALLOWED_DOMAINS and not ADMIN_EMAILS:
        print("WARNING: ALLOWED_EMAIL_DOMAINS and ADMIN_EMAILS are empty, so nobody can sign in.", flush=True)
    threading.Thread(target=COLLECTOR.run_forever, daemon=True).start()
    threading.Thread(target=PROV.run_forever, daemon=True).start()
    threading.Thread(target=PEERCACHE.run_forever, daemon=True).start()
    threading.Thread(target=FED.run_forever, daemon=True).start()
    print("automatic compute: %s" % PROVISION, flush=True)
    print("cluster-watch on :%d (domains: %s; admins: %d; mail: %s)" % (
        PORT, ", ".join(sorted(ALLOWED_DOMAINS)) or "none", len(ADMIN_EMAILS),
        "printed to log" if OTP_TO_LOG else ("codes written to " + OTP_FILE) if OTP_FILE and not SMTP_USER else SMTP_HOST or "NOT CONFIGURED"), flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
