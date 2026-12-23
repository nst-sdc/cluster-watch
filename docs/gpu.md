# GPUs

[← Back to the guide](index.md)

Each GPU is an **NVIDIA RTX PRO 4000 with 24 GB of GPU memory**. GPUs are shared in **slices of 8 GB**:

| You ask for | You get |
|---|---|
| 1 share | 8 GB of one card |
| 2 shares | 16 GB of one card |
| 3 shares | a whole card (24 GB), the most one person can have |

A job can't span two cards.

## Ask for one

1. On the dashboard, open the request form.
2. Choose the number of GPU shares, how many days you need it, and why.
3. Pick the admin to ask. You get an e-mail when it's approved or declined.

The GPU is yours for the days you asked for, then it goes back to everyone automatically.

## Use it

- From your laptop: `ssh gpu.rishihood` (or `ssh gpu.adypu`). The first time takes about a minute while it starts.
- Check it: `nvidia-smi`

You can hold a GPU on **one cluster at a time**. If you're waiting for a GPU and the other cluster has one free,
the dashboard offers to run it there instead.

## Please be fair

GPUs are the scarcest thing on the clusters. If you're done early, stop your GPU work so someone else can use it.
A card that is booked but idle is wasted for everyone.
