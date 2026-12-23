"""Keeps a cluster's dashboard on the latest commit of the main branch. Runs every few minutes as a CronJob
(deploy/auto-update.yaml), inside the cluster, with permission only over the dashboard's own code and deployment.

It deploys CODE only: server.py, static/, plugins/ (bundled into one plugins.json) and the guide in docs/ (guide.json). Changes under deploy/ (permissions, settings) are never applied
automatically - a merged pull request cannot give the dashboard more power; an admin applies those by hand.
If the new code does not compile, or the dashboard does not come back healthy, the previous code is put back
and that commit is not tried again."""
import hashlib, io, json, os, py_compile, ssl, sys, tarfile, tempfile, time, urllib.request

REPO = os.environ["REPO"]                      # owner/name on GitHub
BRANCH = os.environ.get("BRANCH", "main")
NS, NAME, CODE = "cluster-watch", "cluster-watch", "cluster-watch-code"
FILES = {"server.py": "server.py", "index.html": "static/index.html", "xterm.js": "static/xterm.js",
         "xterm.css": "static/xterm.css", "addon-fit.js": "static/addon-fit.js"}
SA = "/var/run/secrets/kubernetes.io/serviceaccount"
CTX = ssl.create_default_context(cafile=SA + "/ca.crt")


def kube(method, path, body=None, ctype="application/json"):
    req = urllib.request.Request("https://kubernetes.default.svc" + path, method=method,
                                 data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Authorization": "Bearer " + open(SA + "/token").read(), "Content-Type": ctype})
    return json.loads(urllib.request.urlopen(req, timeout=60, context=CTX).read())


def github(url, accept="application/vnd.github+json"):
    req = urllib.request.Request(url, headers={"Accept": accept, "User-Agent": "cluster-watch-updater"})
    return urllib.request.urlopen(req, timeout=60).read()


DEP = "/apis/apps/v1/namespaces/%s/deployments/%s" % (NS, NAME)
CM = "/api/v1/namespaces/%s/configmaps/%s" % (NS, CODE)
MERGE = "application/merge-patch+json"


def roll(data, commit, note):
    kube("PATCH", CM, {"data": data}, MERGE)
    kube("PATCH", DEP, {"metadata": {"annotations": note},
                        "spec": {"template": {"metadata": {"annotations": {"cluster-watch/commit": commit}}}}}, MERGE)
    end = time.time() + 300
    while time.time() < end:
        time.sleep(5)
        d = kube("GET", DEP)
        st, want = d.get("status", {}), d["spec"].get("replicas", 1)
        if st.get("observedGeneration", 0) >= d["metadata"]["generation"] and st.get("updatedReplicas") == want \
                and st.get("availableReplicas") == want and not st.get("unavailableReplicas"):
            return True
    return False


def plugins(tar, root):
    """plugins/ as one file. A plugin that cannot be read is left out; the dashboard checks each one again itself."""
    out, pre = {}, root + "/plugins/"
    names = set(tar.getnames())
    for n in sorted(names):
        if n.startswith(pre) and n.endswith(".json") and "/" not in n[len(pre):]:
            try:
                p = json.loads(tar.extractfile(n).read().decode())
                if p.get("script"):
                    p["run"] = tar.extractfile(pre + os.path.basename(str(p["script"]))).read().decode()
                out[n[len(pre):-5]] = p
            except (ValueError, KeyError, AttributeError) as e:
                print("plugin %s left out: %s" % (n, e))
    return json.dumps(out, indent=1, sort_keys=True)


def guide(tar, root):
    """docs/*.md as one file. A change to the guide alone is applied without restarting the dashboard."""
    pre, out = root + "/docs/", {}
    for n in sorted(tar.getnames()):
        if n.startswith(pre) and n.endswith(".md") and "/" not in n[len(pre):]:
            out[n[len(pre):-3]] = tar.extractfile(n).read().decode()
    return json.dumps(out, indent=1, sort_keys=True)


def main():
    # The plain download link, not the GitHub API: the API allows only 60 anonymous calls an hour per network address,
    # and a whole campus shares one. The archive carries the commit it was made from.
    raw = github("https://github.com/%s/archive/refs/heads/%s.tar.gz" % (REPO, BRANCH), "*/*")
    tar = tarfile.open(fileobj=io.BytesIO(raw))
    sha = tar.pax_headers.get("comment") or hashlib.sha1(raw).hexdigest()
    dep = kube("GET", DEP)
    notes = dep["metadata"].get("annotations") or {}
    running = (dep["spec"]["template"]["metadata"].get("annotations") or {}).get("cluster-watch/commit", "")
    if sha == running:
        return print("up to date at %s" % sha[:9])
    if sha == notes.get("cluster-watch/bad-commit") and time.time() - float(notes.get("cluster-watch/bad-commit-at") or 0) < 3600:
        # tried again after an hour: the failure may have been the cluster's (a machine in trouble), not the code's
        return print("%s failed before and was put back; trying it again in an hour, or sooner if a newer commit arrives" % sha[:9])
    root = tar.getnames()[0].split("/")[0]
    new = {key: tar.extractfile("%s/%s" % (root, path)).read().decode() for key, path in FILES.items()}
    new["plugins.json"] = plugins(tar, root)
    new["guide.json"] = guide(tar, root)
    old = kube("GET", CM).get("data") or {}
    if all(old.get(k) == v for k, v in new.items() if k != "guide.json") and (running or notes.get("cluster-watch/commit-seen")):
        if old.get("guide.json") != new["guide.json"]:
            # the guide is mounted as a folder, which the cluster refreshes by itself within a minute
            kube("PATCH", CM, {"data": {"guide.json": new["guide.json"]}}, MERGE)
            print("guide updated from %s" % sha[:9])
        # only docs or deploy/ changed: nothing to roll out, so nobody is interrupted
        kube("PATCH", DEP, {"metadata": {"annotations": {"cluster-watch/commit-seen": sha}}}, MERGE)
        return print("no code change in %s" % sha[:9])
    with tempfile.NamedTemporaryFile("w", suffix=".py", delete=False) as f:
        f.write(new["server.py"])
    try:
        py_compile.compile(f.name, doraise=True)
    except py_compile.PyCompileError as e:
        kube("PATCH", DEP, {"metadata": {"annotations": {"cluster-watch/bad-commit": sha, "cluster-watch/bad-commit-at": str(int(time.time()))}}}, MERGE)
        return print("NOT deployed: %s does not compile: %s" % (sha[:9], str(e)[:300]))
    print("deploying %s (was %s)" % (sha[:9], running[:9] or "set by hand"))
    if roll(new, sha, {"cluster-watch/deployed-at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}):
        return print("deployed %s" % sha[:9])
    print("the dashboard did not come back healthy on %s: putting the previous code back" % sha[:9])
    ok = roll(old, running or "previous", {"cluster-watch/bad-commit": sha, "cluster-watch/bad-commit-at": str(int(time.time()))})
    print("previous code is back and healthy" if ok else "PREVIOUS CODE DID NOT COME BACK EITHER: look at the dashboard pod now")
    sys.exit(1)


if __name__ == "__main__":
    main()
