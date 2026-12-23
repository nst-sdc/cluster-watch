# Getting started

[← Back to the guide](index.md)

## Sign in

1. Open the dashboard of either cluster: [Rishihood](https://cluster.airis.org.in) or [Adypu](https://cluster.nstsdc.org).
2. Enter your **institute e-mail**. A 6-digit code arrives by mail. There is no password.
3. The first time, you're asked to connect your GitHub account once. After that, GitHub alone can sign you in.

## Your own space

On first sign-in you get your own private space on the cluster. Only you can see what runs in it.

What everyone gets, free and without asking:

- 2 CPU cores and 4 GB memory reserved, bursting up to 4 cores and 8 GB
- a 20 GB saved folder at `/data`
- no GPU (you [ask for one](gpu.md))

Need more cores, memory or a GPU? Fill in the request form on the dashboard and pick which admin to ask.
The admin gets an e-mail, and you get one when it's approved. Extra resources last for the days you asked for,
then drop back on their own.

## What you can do from the dashboard

- start a Linux workspace, an app, a one-time job or a job on a schedule
- open a terminal in any of your running containers, and read live logs
- connect VS Code on your laptop (the VS Code button), or set up Python with one click
- see your own usage over time

All of it is explained in [What you can do](what-you-can-do.md).

## Things to know

- **Unused work is stopped.** After 7 days unused you get a warning e-mail; after 14 days your work is stopped.
  Your data is kept, and one click starts it again.
- **When the cluster is full**, new sign-ups wait in a queue and get in in order.
- **Everything you do is logged** (sign-ins, requests, SSH sessions), so admins can help when something goes wrong.
