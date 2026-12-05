#!/bin/sh
# Deploy or update cluster-watch. Run from the repo root on a machine with SSH access to the control plane.
#   ./deploy/deploy.sh            deploy / update
#   DRY=1 ./deploy/deploy.sh      validate against the API server without changing anything
set -eu
REMOTE="${REMOTE:-nst-cluster}"
DRY_FLAG=""; [ "${DRY:-}" = "1" ] && DRY_FLAG="--dry-run=server"
cd "$(dirname "$0")/.."
if [ -z "${DRY:-}" ] && grep -q "CHANGE-ME" deploy/k8s.yaml; then
  echo "Set ALLOWED_EMAIL_DOMAINS and ADMIN_EMAILS in deploy/k8s.yaml first." >&2; exit 1
fi
ssh "$REMOTE" "kubectl apply $DRY_FLAG -f -" < deploy/k8s.yaml
# The code is too large for a plain apply (which copies it into an annotation), so it is applied server-side.
python3 tools/bundle_plugins.py > /tmp/cluster-watch-plugins.json
kubectl create configmap cluster-watch-code -n cluster-watch --from-file=plugins.json=/tmp/cluster-watch-plugins.json \
  --from-file=server.py --from-file=index.html=static/index.html --from-file=xterm.js=static/xterm.js \
  --from-file=xterm.css=static/xterm.css --from-file=addon-fit.js=static/addon-fit.js --dry-run=client -o yaml \
  | ssh "$REMOTE" "kubectl apply --server-side --force-conflicts $DRY_FLAG -f -"
[ -n "$DRY_FLAG" ] && exit 0
ssh "$REMOTE" '
  if ! kubectl get secret cluster-watch-mail -n cluster-watch >/dev/null 2>&1; then
    echo "NOTE: no mail account yet, so sign-in codes are written to /data/codes.log in the pod, not e-mailed." >&2
    echo "  To send real e-mail: kubectl create secret generic cluster-watch-mail -n cluster-watch --from-literal=host=SMTP_SERVER --from-literal=port=587 --from-literal=user=SMTP_LOGIN --from-literal=password=SMTP_KEY --from-literal=from=cluster@nstsdc.org" >&2
  fi
  kubectl rollout restart deployment/cluster-watch -n cluster-watch
  kubectl rollout status deployment/cluster-watch -n cluster-watch --timeout=180s'
