# Where to keep your data

[← Back to the guide](index.md)

## The one rule: keep everything in `/data`

- **`/data` is saved.** It survives restarts, stops and updates.
- **Everything else is lost when the container restarts**, including programs you installed with `apt`.

## Install tools

Containers start almost empty. The quickest way is the **Set up Python** button on the dashboard (see
[Plugins](plugins.md)), which installs the usual tools and makes the environment below for you. Or install by hand:

```
apt-get update
apt-get install -y python3 python3-pip python3-venv git rsync
```

You'll need to do this again after a restart.

## Python packages that survive restarts

Make a virtual environment *inside* `/data`:

```
cd /data
python3 -m venv venv
. venv/bin/activate
pip install numpy torch
```

Next time, just run `. /data/venv/bin/activate`.

## Space is limited

Your folder is 20 GB by default; you can ask for more on the dashboard. The disks on the GPU machines are shared
by everyone and are filling up, so:

- don't keep several copies of the same dataset or model
- delete old checkpoints you don't need
- keep code on GitHub, not only on the cluster
- the cluster has **no backup**: copy anything important (final models, results) back to your laptop or cloud drive
