#!/bin/sh
# Switch web addresses and the VS Code workspace on or off, on the Pune cluster. Run from the repo root.
#   ./deploy/web-addresses.sh on     students may give an app an address like name.nstsdc.org, and start a VS Code workspace
#   ./deploy/web-addresses.sh off    no new addresses or workspaces (existing ones keep working until removed)
# "on" grants the dashboard one more permission (the last rule in deploy/provision-rbac.yaml): to list, create and
# delete Ingress objects. It uses it only inside a student's own namespace, after checking the address is not
# reserved and not already taken anywhere in the cluster.
set -eu
MODE="${1:?say on or off}"
REMOTE="${REMOTE:-nst-cluster}"
cd "$(dirname "$0")/.."
case "$MODE" in on) DOMAIN="nstsdc.org";; off) DOMAIN="";; *) echo "say on or off" >&2; exit 1;; esac
[ "$MODE" = on ] && ssh "$REMOTE" "kubectl apply -f -" < deploy/provision-rbac.yaml
ssh "$REMOTE" "kubectl set env deployment/cluster-watch -n cluster-watch APP_DOMAIN=$DOMAIN && kubectl rollout status deployment/cluster-watch -n cluster-watch --timeout=180s"
python3 - "$DOMAIN" <<'PY'
import re, sys
p = "deploy/k8s.yaml"; s = open(p).read()
s2 = re.sub(r'\{name: APP_DOMAIN, value: "[^"]*"\}', '{name: APP_DOMAIN, value: "%s"}' % sys.argv[1], s, count=1)
open(p, "w").write(s2)
PY
echo "Web addresses and workspaces are now: $MODE"
