# How it works

[← Back to the guide](index.md)

## The pieces

**Machines.** Each cluster is a few computers in a server room. Some are small, and some are big **GPU machines**
(64 GB memory, 24 CPU cores, one NVIDIA RTX PRO 4000 graphics card with 24 GB of its own memory).

**Kubernetes.** Software that joins those machines into one big computer. You never pick a machine: you say
"run this", and Kubernetes finds a machine with room. If a machine fails, it starts your work on another.

**Your space.** When you first sign in, you get your own private space on the cluster (Kubernetes calls it a
*namespace*). Everything you start lives there. Other students can't see inside it, and you can't see inside theirs.

**Containers.** Everything you run is a **container**: a small, separate Linux computer made from an **image**
(a ready-made starting point like "Debian 12" or "PyTorch with CUDA"). You can start many, stop them and start them
again. A container is thrown away and rebuilt when it restarts. That's why only your **saved folder** survives.

**Your saved folder, `/data`.** A disk that belongs to you and is attached to your containers at `/data`.
Files you put there survive restarts. Files anywhere else don't.

**Your allowance.** How much of the cluster you may use at once: CPU cores, memory and GPU. Everyone starts with
the same small amount. More is a request an admin approves, and it lasts the number of days you asked for.

**The dashboard.** The website where you do all of this: sign in, start and stop work, see logs, ask for more.
It talks to Kubernetes *as you*, so it can only touch your own space, and the cluster enforces your allowance.

## What happens when…

**…you sign in for the first time.** You get your space, a saved folder and the standard allowance. If the
cluster is full, you wait in a queue and get in in order.

**…you start something.** You pick what to run on the dashboard. Kubernetes finds a machine with room and starts
the container. Your work appears in **Your work**, with buttons to stop it, read its logs or open a terminal in it.

**…you type `ssh rishihood`.** A small helper on your laptop carries the connection over the dashboard's ordinary
web address into your **home base**: a small Debian container of your own, started for you if it was off. See
[SSH](ssh-and-vscode.md).

**…you ask for a GPU.** The admin you picked gets an e-mail and approves it. Your allowance goes up straight away,
and `ssh gpu.rishihood` opens a container with the GPU. When the days run out, the GPU goes back to everyone.

**…you forget about your work.** After 7 days unused you get an e-mail. After 14 days your work is stopped, so
others can use the room. Your data stays, and one click starts it again.

## Two clusters, one account

Rishihood and Adypu are separate clusters on separate campuses, each with its own dashboard. Your account works
on both, and each dashboard can start and show your work on the other one. You can run CPU work on both at once,
but a GPU on only one at a time. If you're waiting for a GPU and the other cluster has one free, the dashboard
offers to run it there instead.

## What's watched

Everything is logged: sign-ins, requests, approvals, SSH sessions. That way, when something goes wrong, an admin
can see what happened. You can always see your own usage over time on the dashboard.
