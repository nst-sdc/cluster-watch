# Runs inside the student's own container when they press "Set up Python". Safe to run again: it only adds what is missing.
need=""
for t in python3 git rsync htop; do command -v "$t" >/dev/null 2>&1 || need="$need $t"; done
command -v python3 >/dev/null 2>&1 && ! python3 -c "import venv, ensurepip" >/dev/null 2>&1 && need="$need venv"
command -v python3 >/dev/null 2>&1 && ! python3 -m pip --version >/dev/null 2>&1 && need="$need pip"
if [ -n "$need" ]; then
  echo "Installing:$need"
  if [ "$(id -u)" != 0 ]; then
    echo "This container does not run as root, so programs cannot be installed here. Use your home base (ssh <cluster>) instead."
  elif command -v apt-get >/dev/null 2>&1; then
    { apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends \
        python3 python3-pip python3-venv git rsync htop ca-certificates; } >/tmp/python-setup.log 2>&1 \
      || { echo "Installing failed. The last lines of the installer:"; tail -n 8 /tmp/python-setup.log; exit 1; }
  elif command -v apk >/dev/null 2>&1; then
    apk add --no-cache python3 py3-pip git rsync htop >/tmp/python-setup.log 2>&1 \
      || { echo "Installing failed. The last lines of the installer:"; tail -n 8 /tmp/python-setup.log; exit 1; }
  else
    echo "This image has no apt-get or apk to install with."
  fi
fi
command -v python3 >/dev/null 2>&1 || { echo "Python is not available in this container."; exit 1; }
V=/data/venv; { [ -d /data ] && [ -w /data ]; } || V="$HOME/venv"
# The saved folder is shared by all your containers. An environment made with another Python version does not work
# here, so this container gets its own, named after its version, and the other one is left alone.
T=$(python3 -c 'import sys; print("%d.%d" % sys.version_info[:2])'); [ -f /etc/alpine-release ] && T="$T-musl"
made_for() {   # what an environment was made for: our marker, or else the Python version it records
  cat "$1/.made-for" 2>/dev/null || sed -n 's/^version *= *\([0-9]*\.[0-9]*\).*/\1/p' "$1/pyvenv.cfg" 2>/dev/null
}
[ -e "$V" ] && [ "$(made_for "$V")" != "$T" ] && V="$V-$T"
if [ -x "$V/bin/python" ] && "$V/bin/python" -m pip --version >/dev/null 2>&1; then
  echo "Your Python environment is already at $V."
else
  echo "Making a Python environment at $V (kept across restarts when it is in /data)..."
  python3 -m venv "$V" || { echo "Could not make the environment."; exit 1; }
  echo "$T" >"$V/.made-for"
  "$V/bin/python" -m pip install -q --upgrade pip >/dev/null 2>&1
fi
# New terminals in this container start inside the environment.
L=". \"$V/bin/activate\""
[ -n "$HOME" ] && { grep -qsF "$L" "$HOME/.bashrc" || echo "$L" >>"$HOME/.bashrc"; }
echo
echo "Ready:"
echo "  $(python3 --version 2>&1), pip $("$V/bin/python" -m pip --version 2>/dev/null | cut -d' ' -f2), $(git --version 2>/dev/null || echo 'no git')"
echo "  environment: $V (new terminals start inside it)"
echo "  install packages with: pip install numpy pandas torch"
