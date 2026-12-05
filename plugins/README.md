# Plugins

A plugin is one more way of using the cluster: from VS Code on your laptop, in a Jupyter notebook, or whatever
you would like that is not here yet. Each plugin is a small file in this folder. To add one, open a pull request
with your file; once it is merged it appears on the dashboard for everyone.

Plugins contain no code that runs in the dashboard. They only describe something that runs **inside the person's
own container, in their own namespace**, so everything a plugin starts is counted, limited and shown on the
dashboard like any other work.

There are two kinds.

## `connect`: a button on a running container

Pressing the button opens the terminal window and runs your script inside the container, as that person.
Use it for anything that links an already running container to a tool: an editor, a file sync, a debugger.

`plugins/vscode.json`:

```json
{
  "type": "connect",
  "title": "VS Code",
  "about": "Work in this container from VS Code on your own laptop",
  "note": "What the person should do, shown under the terminal window.",
  "script": "vscode.sh",
  "skip": ["shell"]
}
```

| Field | Meaning |
|---|---|
| `title` | The button's text (at most 60 characters) |
| `about` | Shown when the pointer rests on the button |
| `note` | Plain text shown under the terminal window (at most 700 characters) |
| `script` | A shell script in this folder (at most 8000 characters), run with `sh` |
| `skip` | Kinds of work that get no button: `app`, `job`, `cron`, `workspace`, `shell` |

Rules for the script:

- It runs with plain `sh`, in images you do not control. Check that a tool exists before using it.
- `$NAME` is the work's name, at most 20 characters.
- Keep anything worth keeping under `/data` (the saved folder) when it exists; everything else resets on restart.
- Running it twice must be safe: the person presses the button again after every restart.
- Never ask for, print or send anywhere a password or token that is not the person's own.

## `start`: a choice in the "What do you want to start?" list

Starts a container from your image that serves a web page, and gives it a web address, the person's saved
folder at `/data`, and a generated password.

`plugins/jupyter.json`:

```json
{
  "type": "start",
  "title": "A Jupyter notebook (JupyterLab in your browser)",
  "tag": "Jupyter notebook",
  "help": "Shown under the form when this choice is picked.",
  "image": "quay.io/jupyter/scipy-notebook:python-3.12",
  "gpu_image": "quay.io/jupyter/pytorch-notebook:cuda12-python-3.12",
  "port": 8888,
  "command": ["start-notebook.py", "--ServerApp.ip=0.0.0.0", "--ServerApp.port=8888", "--ServerApp.root_dir=/data"],
  "password_env": "JUPYTER_TOKEN",
  "env": {"HOME": "/data"},
  "name": "notebook",
  "placeholder": "yourname-lab"
}
```

| Field | Meaning |
|---|---|
| `title` | The text in the list |
| `tag` | Short label shown under the work's name |
| `help` | Plain text shown under the form |
| `image` | The container image |
| `gpu_image` | Optional: the image used when the person asks for a GPU. Without it (or `"gpu": true`) no GPU can be asked for |
| `port` | The port your web page is served on |
| `command` | Optional: the program and its arguments, as a list. Left out, the image's own start command runs |
| `password_env` | Optional: the variable your program reads its password or token from. The password is shown to the person on the dashboard |
| `env` | Optional: other variables, as text |
| `name`, `placeholder` | Optional: suggestions for the work's name and web address |

Rules for the image:

- It must serve plain HTTP on `port`, on all addresses (`0.0.0.0`), and work when run as a user other than root.
- It must be protected by the password in `password_env`. A page anyone can open is not accepted.
- Use an image anyone can pull, pinned to a version (not `latest`).

## Trying yours

1. Put your files in this folder.
2. Run `python3 tools/bundle_plugins.py > /dev/null` to check they are valid JSON.
3. Start the dashboard from your checkout; it reads this folder directly and prints `plugin <name> skipped: <reason>`
   for any file it does not accept.
4. In the pull request, say what you tested it on (which image, with and without a saved folder).
