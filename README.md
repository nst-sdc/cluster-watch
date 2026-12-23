# cluster-watch

**Using the cluster?** Read the student guide at `/guide/` on each dashboard ([Rishihood](https://cluster.airis.org.in/guide/), [Adypu](https://cluster.nstsdc.org/guide/); source in `docs/`) and ask questions in the [cluster Slack channel](https://app.slack.com/client/T09FPCZRNN4/C0CNLT1PWP5).

Live view of who is using the cluster. Every owner is one bucket; the level is the CPU they are using right now.

- **Sign-in** is by a 6-digit code e-mailed to an institution address (`ALLOWED_EMAIL_DOMAINS`). No passwords.
  Nothing is visible without signing in.
- **Members** see every bucket's live totals and the nodes, and can open only their own bucket's profile,
  history and pods. An address owns a bucket when an admin links it (People and access) or the namespace
  carries the annotation `nst.io/email: a@x,b@x`.
- **Admins** (`ADMIN_EMAILS`) see everything, link people to buckets, and read the access log
  (sign-ins, profile views, refusals, ownership changes).

## Automatic compute (`PROVISION`)

- `off`: sign-in and monitoring only. `plan`: everything below is decided and logged, nothing is created.
  `live`: namespaces are created (needs `deploy/provision-rbac.yaml`).
- First sign-in gives one namespace `s-<name>-<hash>` at the standard student quota (2 cores / 4 GiB reserved, 4 / 8 GiB
  limit, 20 GiB storage, 20 pods, no GPU), built like the existing student namespaces and annotated with the owner's address.
- Above `CAPACITY_LIMIT` (80% of CPU reserved) new people wait in a queue and are granted in order.
- More cores, memory, a GPU, or an exemption from idle stops is a request an admin approves; it lasts the
  requested days and then drops back to the minimum.
- Unused for `IDLE_WARN_DAYS` (7): warning e-mail. `IDLE_STOP_DAYS` (14): workloads scaled to zero, data kept,
  one click to start again.
- Only namespaces labelled `app.kubernetes.io/managed-by=cluster-watch` are ever written to.
- Each new namespace gets a network policy: only its own pods and the ingress can connect in.
- Browser workspace (live mode): start an app from an image, see its logs, restart or remove it. Every action
  is made with the student's own service-account token, so the cluster's permissions and quota decide.
- "Your work" also offers: jobs that run once and stop (time limit, logs kept 7 days), a saved folder per
  person mounted at `/data` (`STORAGE_CLASS`, `FOLDER_GI`), a terminal in any running container and live logs
  (WebSocket relays `/ws/term` and `/ws/logs`, again with the student's own token; xterm.js is vendored in
  `static/`).
- With `APP_DOMAIN` set (and the ingress rules in `deploy/provision-rbac.yaml` applied) an app can be given a
  web address `name.<APP_DOMAIN>`, and people can start a browser workspace (code-server, `WORKSPACE_IMAGE`)
  at such an address, protected by a generated password. Addresses already used anywhere in the cluster, and
  the names in `RESERVED_HOSTS`, are refused. Students cannot create ingresses themselves.
- Two clusters, one page (`Federation` in server.py): with `PEERS` and `PEER_TOKEN` set on both dashboards, a
  person signed in at either can start, see and remove their work on the other (`POST /api/peer/do`, the home
  dashboard vouching for the e-mail; never for admins). Terminals and logs on the other cluster connect the
  browser straight to that dashboard with a one-minute signed pass. CPU work may run on both; GPUs are one
  cluster at a time per person (a cluster that does not answer never blocks the other). Waiting for a GPU on
  both is allowed: when one starts, that dashboard tells the other (`yield`), which pauses the copy still
  waiting (job suspended / app scaled to zero, nothing deleted, Restart resumes it). If both start at once the
  earlier one keeps its GPU. While something waits for a GPU and another cluster has one free, the page
  offers "Run it there instead" (`POST /api/me/move`: started there first, then removed here). A GPU approval
  counts on every cluster: each dashboard copies what the others' admins approved (`allowance`, same expiry),
  because the admins are central and a person can only hold a GPU on one cluster at a time. Each dashboard still
  only ever writes to its own cluster. `PUBLIC_URL` is the address a dashboard tells its peers to use.
- Controls on each row of Your work, modelled on Rancher's workload actions: Stop / Start, Restart, Run again (ended jobs), Edit
  (image, command, size) with one-step Previous version, History (cluster events), Remove; scheduled jobs (CronJob,
  `CRON_TZ`, default India time); a kubectl shell (`SHELL_IMAGE`, a two-hour job running as the person's own service
  account, so it is limited to their namespace).
- All view and outages: the switcher has All (totals and machines of every cluster). Each dashboard keeps the last
  readings of its peers in `/data/peer-<name>.json` and goes on showing them, with since-when and a likely cause, when
  a peer stops answering.
- Members see only their own bucket; the rest of the cluster reaches them as anonymous totals.

Tested end to end on a throwaway k3s in Docker (`rancher/k3s`, the real manifests with `PROVISION=live`):
grant, quota, isolation between two students (permissions and network), boost and expiry, idle stop, start again.

One Python file, standard library only, read-only access to the Kubernetes API. Usage comes from
metrics-server (refreshes about every 15 s), GPU readings from the DCGM exporter and the HAMi monitor.

## SSH into your own container

Each person's space shows an `ssh <cluster>` line and a one-time set-up command for a laptop (Python 3, nothing else).
After that `ssh`, `scp` and VS Code's Remote-SSH work from anywhere, with no port opened and no VPN:

- the laptop's helper carries the connection over the dashboard's ordinary web address (`/ws/ssh`), and the dashboard
  passes it to an SSH server that listens only inside the person's own container;
- `ssh <cluster>` opens their home base (started for them if it is off); `ssh NAME.<cluster>` opens another running
  piece of their work, when its image runs as root and has a package installer;
- it is their container in their namespace, so it is counted, limited and stopped like the rest of their work, and
  every connection is in the access log;
- an admin can switch SSH off for one person (open sessions end at once), and a person can make a new access key.

Admins set what one person may use with the plus and minus controls under People → Projects and work → Allowance.
A change applies at once; work already running is not stopped.

## History

Usage is written to SQLite in `DATA_DIR` (a 2Gi Longhorn volume in the cluster): one row per active bucket
per minute, kept 8 days, and hourly rollups kept for good. History starts when the dashboard starts
recording; usage from before that cannot be recovered. `GET /api/history?bucket=<id>&range=1h|6h|24h|7d|30d|all`
(omit `bucket` for the whole cluster).

## Who owns what

1. `OWNER_MAP` env (JSON, namespace -> owner) wins.
2. Namespace label `nst.io/owner` or `owner`.
3. A namespace named exactly like a known owner joins that owner.
4. In `SPLIT_NAMESPACES` (default `apps`) the pod name prefix before the first `-` is the owner.
5. Rancher, k3s and operator namespaces form one "Cluster services" bucket.
6. Anything else is a project bucket named after its namespace.

## Run locally

    ssh -L 18001:127.0.0.1:18001 nst-cluster 'kubectl proxy --port=18001'
    KUBE_API=http://127.0.0.1:18001 ALLOWED_EMAIL_DOMAINS=example.edu ADMIN_EMAILS=admin@example.edu \
      OTP_TO_LOG=1 PORT=8099 python3 server.py     # OTP_TO_LOG prints codes instead of mailing them

## Deploy

    DRY=1 ./deploy/deploy.sh   # validate only
    ./deploy/deploy.sh         # apply

Before the first deploy: set `ALLOWED_EMAIL_DOMAINS`, `ADMIN_EMAILS` and the SMTP host in `deploy/k8s.yaml`,
and create the `cluster-watch-mail` secret (sender address and app password) that sends the codes.

Change the hostname in `deploy/k8s.yaml` (Ingress) before the first deploy if `cluster.nstsdc.org` is not wanted.

## Contributing, and how changes reach the clusters

This repository is open so that the people who use the clusters can improve the dashboard.

- Open a pull request against `main`. Every pull request is checked automatically: the server must compile and
  start, and the page's script must parse (`.github/workflows/check.yml`).
- When a maintainer merges it, each cluster notices within five minutes and rolls its dashboard to the new
  commit by itself (`deploy/auto_update.py`, run as a CronJob from `deploy/auto-update.yaml`). If the new code
  does not come back healthy, the cluster puts the previous code back and waits for a newer commit.
- Only `server.py` and `static/` are deployed automatically. Anything under `deploy/` (permissions, settings)
  is applied by an admin by hand, so a merged change can never give the dashboard more power on its own.
- No addresses, passwords or tokens live in this repository: admin addresses, the mail account, the GitHub app
  secret and the token the two dashboards share are Kubernetes secrets on each cluster.

Run it on your laptop without a cluster: `OTP_TO_LOG=1 ALLOWED_EMAIL_DOMAINS=example.edu python server.py`,
then open http://localhost:8080 (sign-in codes are printed in the terminal).
