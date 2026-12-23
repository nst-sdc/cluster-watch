# What you can do

[← Back to the guide](index.md)

On the dashboard, open **Your work** and press **Start**. The first question is *What do you want to start?*

## The kinds of work

| Choose | What it is | Good for |
|---|---|---|
| **A Linux workspace to develop in** | A container with a terminal: Debian, Ubuntu, Python, or CUDA/PyTorch for GPU work | Everyday development, trying things, GPU experiments |
| **An app that keeps running** | A website, API or bot that stays up | Long-running services and bots |
| **A job that runs once and stops** | Runs a command until it finishes, with a time limit. Its logs are kept 7 days | Training a model, running tests |
| **A job that repeats on a schedule** | Runs on a timetable you set, in India time | Nightly tests, backups, scrapers |
| **A kubectl shell** | A terminal with `kubectl` signed in as you, limited to your own space, for two hours | Learning Kubernetes on real work |

For most images you can also pick **Another image…** and type any public image name, such as `node:22`.

## Coming soon: web addresses

The dashboard can give an app its own web address (such as `yourname-lab.airis.org.in`), and with it a
**coding workspace** (VS Code in your browser) and a **Jupyter notebook**, both password-protected. This isn't
switched on yet on either cluster. Until then, use VS Code from your laptop (the VS Code button or `ssh`), and run
Jupyter inside your container from VS Code.

## The buttons on your work

| Button | What it does |
|---|---|
| **Stop / Start** | Stops it without deleting anything; Start brings it back |
| **Restart** | Starts it fresh (anything outside `/data` resets) |
| **Terminal** | A shell inside the running container, in your browser |
| **Logs** | What it's printing, live |
| **Edit** | Change the image, command or size. **Previous version** undoes the last edit |
| **History** | What the cluster did with it (started, stopped, ran out of memory…) |
| **Run again** | For a finished job: run it once more |
| **Remove** | Deletes it. Your saved folder is not touched |
| **Plugin buttons** | Extra tools such as VS Code, Set up Python and Check the GPU. See [Plugins](plugins.md) |

## Your home base

You also have a **home base**: one small Debian container of your own, which the dashboard starts for you
whenever you need it. `ssh rishihood` opens it, and the VS Code button can open it too. It has your saved folder
and `kubectl` signed in as you, so from it you can start and inspect the rest of your work.

## Asking for more

The request form on the dashboard asks for more CPU, memory, GPU shares or a bigger saved folder, for a number of
days, and you pick which admin to ask. You get an e-mail when it's decided. When the days end, it drops back
on its own.
