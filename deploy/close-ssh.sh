#!/bin/sh
# Close direct logins on a GPU machine, so that all work goes through the dashboard and is counted.
# Keeps ONE admin login (key only). Run from a laptop that can already ssh to the machine with a key:
#   ./deploy/close-ssh.sh <ssh-host> <admin-login-to-keep> [other logins to close...]
#   ./deploy/close-ssh.sh gpu-machine-1 adminlogin student1 student2
# It asks once for the admin login's sudo password. Undo: delete /etc/ssh/sshd_config.d/10-admins-only.conf,
# restart ssh, and `sudo usermod -U -e "" <login>` for each closed login. Nobody's files are deleted.
set -eu
HOST="${1:?ssh host}"; KEEP="${2:?admin login to keep}"; shift 2
ssh -t "$HOST" "sudo sh -c '
  set -eu
  test -s /home/$KEEP/.ssh/authorized_keys || { echo \"$KEEP has no SSH key here: add one first, or you will lock yourself out\" >&2; exit 1; }
  for u in $*; do
    usermod -L -e 1 \$u                      # no password, no key, no login
    gpasswd -d \$u sudo >/dev/null 2>&1 || true
    loginctl terminate-user \$u 2>/dev/null || true
    pkill -KILL -u \$u 2>/dev/null || true   # ends what they left running, which frees the GPU memory it held
    echo \"closed: \$u\"
  done
  printf \"AllowUsers $KEEP\nPasswordAuthentication no\nPermitRootLogin no\n\" > /etc/ssh/sshd_config.d/10-admins-only.conf
  sshd -t && (systemctl reload ssh 2>/dev/null || systemctl reload sshd)
  if snap list ollama >/dev/null 2>&1; then snap stop --disable ollama; echo \"stopped: ollama on the machine\"; fi
  echo \"GPU now:\"; nvidia-smi --query-gpu=memory.used,memory.total --format=csv,noheader
'"
