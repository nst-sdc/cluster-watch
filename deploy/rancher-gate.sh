#!/bin/sh
# Switch the Rancher gate on, to preview, or off. Run from the repo root. Adypu (Pune) unless told otherwise:
#   CLUSTER=rishihood ./deploy/rancher-gate.sh preview     the same, on Rishihood's own Rancher
#   ./deploy/rancher-gate.sh preview    grant the permission and only SHOW which Rancher accounts would be switched off
#   ./deploy/rancher-gate.sh enforce    switch off Rancher GitHub accounts with no institute e-mail behind them
#   ./deploy/rancher-gate.sh off        stop; then switch back on every account the dashboard had switched off
set -eu
MODE="${1:?say preview, enforce or off}"
if [ "${CLUSTER:-adypu}" = rishihood ]; then
  REMOTE="${REMOTE:-nst-rn1}"; K="sudo -n k3s kubectl"; SITE="https://cluster.airis.org.in"
else
  REMOTE="${REMOTE:-nst-cluster}"; K="kubectl"; SITE="https://cluster.nstsdc.org"
fi
cd "$(dirname "$0")/.."
case "$MODE" in preview|enforce|off) ;; *) echo "say preview, enforce or off" >&2; exit 1;; esac
ssh "$REMOTE" "$K apply -f -" < deploy/rancher-gate-rbac.yaml
ssh "$REMOTE" "$K set env deployment/cluster-watch -n cluster-watch RANCHER_GATE=$MODE && $K rollout status deployment/cluster-watch -n cluster-watch --timeout=180s"
if [ "$MODE" = off ]; then
  ssh "$REMOTE" 'K="'"$K"'"
    for u in $($K get users.management.cattle.io -o jsonpath="{range .items[?(@.metadata.annotations.cluster-watch/switched-off)]}{.metadata.name} {end}"); do
      $K patch users.management.cattle.io "$u" --type=merge -p "{\"enabled\":true,\"metadata\":{\"annotations\":{\"cluster-watch/switched-off\":null}}}"
    done'
fi
echo "Rancher gate is now: $MODE. See Who is who on $SITE (admin sign-in)."
