# SSH, VS Code and copying files

[← Back to the guide](index.md)

You can reach your space from your laptop's terminal, from any Wi-Fi, with no VPN.

## What is SSH?

**SSH** ("secure shell") is the standard way to use another computer's terminal from your own. You type commands
in your laptop's terminal, they run on the other computer, and you see the results, all over an encrypted
connection. It's how almost everyone works on servers and clusters.

With SSH you can:

- run commands in your container as if you were sitting at it
- copy files both ways (`scp`, `rsync`)
- connect editors like **VS Code** to it, so you edit on the cluster with your own editor
- keep long jobs running after you disconnect

**How it reaches the cluster here.** The cluster's machines are not directly on the internet. The setup command
installs a small helper on your laptop. When you type `ssh rishihood`, the helper carries the connection over the
dashboard's normal web address (the same one your browser uses) into your own container. That's why no VPN and no
special network are needed. Your access key stays on your laptop, and you can make a new one on the dashboard.

## Set up your laptop (once per laptop, per cluster)

1. On the dashboard, open the SSH box in your space.
2. Copy the setup command and run it in your laptop's terminal. It needs only Python 3.
3. Now type `ssh rishihood` (or `ssh adypu`). You're inside your own container.

Setting up once covers both the normal container and the GPU one on that cluster.
Using both clusters? Run the setup command from each cluster's dashboard.

## Commands

| What | Command |
|---|---|
| open your container | `ssh rishihood` |
| open your GPU container (after a GPU is approved) | `ssh gpu.rishihood` |
| open another running app of yours | `ssh NAME.rishihood` |
| copy a file up | `scp myfile.txt rishihood:/data/` |
| copy a file down | `scp rishihood:/data/result.txt .` |
| copy a whole folder up (much faster than `scp -r`) | `tar cz myfolder \| ssh rishihood 'tar xz -C /data'` |

Replace `rishihood` with `adypu` for the other cluster.

## VS Code

- **Remote-SSH (recommended):** install the *Remote - SSH* extension, press F1,
  choose *Remote-SSH: Connect to Host*, then pick `rishihood` (or `gpu.rishihood`). Open the `/data` folder.
- **VS Code button on the dashboard:** opens a tunnel from your container. In VS Code, use the
  *Remote - Tunnels* extension and sign in with the same GitHub account, or open it at `vscode.dev`.

## Keep something running after you close your laptop

```
nohup python3 train.py > /data/train.log 2>&1 &
tail -f /data/train.log
```

Ctrl+C stops only `tail`; the job keeps running. Check it later with `ssh rishihood 'tail /data/train.log'`.
