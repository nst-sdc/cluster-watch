# NST Cluster Guide

NST has two computer clusters for students: shared machines with powerful GPUs that you can use for projects,
training models, running apps and learning. You use them through a website (the **dashboard**) and, if you like,
from your laptop's terminal or VS Code.

| Cluster | Dashboard | From your laptop |
|---|---|---|
| Rishihood | <https://cluster.airis.org.in> | `ssh rishihood` |
| Adypu | <https://cluster.nstsdc.org> | `ssh adypu` |

One sign-up with your institute e-mail works on both.

**Stuck? Ask in the [cluster Slack channel](https://app.slack.com/client/T09FPCZRNN4/C0CNLT1PWP5).**
Found a bug in the dashboard? [Open an issue on GitHub](https://github.com/nst-sdc/cluster-watch/issues/new).

## New here? Read in this order

1. [How it works](how-it-works.md): the big picture in plain words, in five minutes
2. [Getting started](getting-started.md): sign in and what you get for free
3. [What you can do](what-you-can-do.md): every kind of work you can start, and the buttons on it
4. [SSH, VS Code and copying files](ssh-and-vscode.md): what SSH is, and working from your laptop
5. [Plugins](plugins.md): VS Code, Jupyter, Set up Python, Check the GPU, and how to add your own
6. [GPUs](gpu.md): how to ask for one and how to use it
7. [Where to keep your data](data.md): what survives a restart and what doesn't
8. [Problems and answers](faq.md): when something doesn't work

## The five things to remember

- Sign in with your institute e-mail; there is no password.
- Only **`/data`** is saved. Everything else resets when a container restarts.
- More CPU, memory or a GPU is a **request** an admin approves, for a number of days.
- Work you leave unused for **14 days is stopped** (you get e-mails first, and your data is kept).
- GPUs are shared and scarce: **stop GPU work when you're done.**
