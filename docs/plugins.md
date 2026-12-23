# Plugins

[← Back to the guide](index.md)

A **plugin** is an extra way of using the cluster that someone added to the dashboard: a button on your running
work, or a choice in the start form. Plugins run **inside your own container**, as you, so they can't touch
anyone else's work and they count against your own allowance like everything else.

## Plugins you can use now

| Plugin | Where | What it does |
|---|---|---|
| **VS Code** | A button on your running work and on your home base | Connects VS Code on your laptop to the container through a tunnel. The first time, you approve it with your GitHub account. Then use the *Remote - Tunnels* extension, or open it at `vscode.dev` |
| **Set up Python** | A button on your running work and on your home base | Installs Python, pip, git, rsync and htop if they're missing, and makes a Python environment at `/data/venv` that is kept across restarts. New terminals start inside it. Press it again after a restart; it only adds what's missing |
| **Check the GPU** | A button on your running work | Shows the GPU the container has and how busy it is, and whether PyTorch can use it, with a small test calculation |
| **Jupyter notebook** | A choice in the start form | JupyterLab in your browser, with a password. **Needs web addresses, which aren't switched on yet** |

**Set up Python and different images.** Your saved folder is shared by all your containers. If one container
has a different Python version from the one that made `/data/venv`, it gets its own environment instead,
such as `/data/venv-3.12`, so neither breaks the other.

## Make your own

Have an idea, such as a tool you'd like one click away, a different notebook, or a database viewer? A plugin is a
small file, and you add it with a pull request:

1. Read the [plugin instructions](https://github.com/nst-sdc/cluster-watch/blob/main/plugins/README.md) in the repository.
2. **A button** (`connect`): a JSON file plus a short shell script that runs inside the container.
   [`python-setup`](https://github.com/nst-sdc/cluster-watch/blob/main/plugins/python-setup.sh) is a simple example.
3. **A start choice** (`start`): a JSON file naming a public image that serves a web page with a password.
   [`jupyter`](https://github.com/nst-sdc/cluster-watch/blob/main/plugins/jupyter.json) is the example.
4. Test it in a container on your laptop or on the cluster, then open a pull request saying what you tested.

Once it's merged, it appears on both dashboards for everyone within a few minutes.

Rules that keep everyone safe: the script must be safe to run twice, must keep anything worth keeping in `/data`,
and must never ask for or send anyone's password or token.
