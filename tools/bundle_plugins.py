"""Prints plugins/ as the single plugins.json a cluster is given (each script read into "run").
Run from the repository root:  python3 tools/bundle_plugins.py > plugins.json"""
import json, os, sys

folder, out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "plugins"), {}
for fn in sorted(os.listdir(folder)):
    if fn.endswith(".json"):
        p = json.load(open(os.path.join(folder, fn)))
        if p.get("script"):
            p["run"] = open(os.path.join(folder, os.path.basename(p["script"]))).read()
        out[fn[:-5]] = p
json.dump(out, sys.stdout, indent=1, sort_keys=True)
