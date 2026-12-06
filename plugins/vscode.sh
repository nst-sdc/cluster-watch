# Runs inside the student's own container when they press "VS Code". $NAME is the work's name (at most 20 characters).
D=/data/.vscode-tunnel; { [ -d /data ] && [ -w /data ]; } || D=/tmp/.vscode-tunnel
mkdir -p "$D" && cd "$D" || { echo "There is no folder here to keep the connector in."; exit 1; }
# Each piece of work keeps its own state: several containers can share the one saved folder.
S="$D/$NAME"; mkdir -p "$S"
C="$D/code --cli-data-dir $S/cli"
W=/; [ -d /data ] && W=/data   # the folder VS Code opens in
if [ ! -x ./code ]; then
  echo "Fetching the VS Code connector (about 10 MB, only the first time)..."
  case "$(uname -m)" in aarch64|arm64) A=arm64;; *) A=x64;; esac
  if [ -f /etc/alpine-release ]; then O=cli-alpine-$A; else O=cli-linux-$A; fi
  U="https://update.code.visualstudio.com/latest/$O/stable"
  if command -v curl >/dev/null 2>&1; then curl -fsSL "$U" -o code.tgz
  elif command -v wget >/dev/null 2>&1; then wget -qO code.tgz "$U"
  elif command -v python3 >/dev/null 2>&1; then python3 -c "import sys,urllib.request;urllib.request.urlretrieve(sys.argv[1],'code.tgz')" "$U"
  else echo "This image has no curl, wget or python3 to fetch it with."; false; fi \
    && tar -xzf code.tgz && rm -f code.tgz && [ -x ./code ] || { rm -f code.tgz; echo "The connector could not be fetched. Check that this container has internet, then try again."; exit 1; }
fi
cd "$S"
if [ -f pid ] && grep -q tunnel "/proc/$(cat pid)/cmdline" 2>/dev/null && grep -q "vscode.dev/tunnel" tunnel.log 2>/dev/null && ! grep -q "To grant access" tunnel.log; then
  echo "This container is already connected as \"$NAME\"."
else
  # not running, or running but stuck (sign-in lost, or the service refused it): start over
  [ -f pid ] && kill "$(cat pid)" 2>/dev/null; rm -f pid
  if ! $C tunnel user show >/dev/null 2>&1; then
    echo "One-time sign-in: open the link below, enter the code, and approve with your GitHub account."
    $C tunnel user login --provider github || { echo "Sign-in did not finish. Close this and press VS Code again."; exit 1; }
  fi
  : >tunnel.log
  (cd "$W" && nohup $C tunnel --accept-server-license-terms --name "$NAME" >"$S/tunnel.log" 2>&1 & echo $! >"$S/pid")
  i=0; while [ $i -lt 15 ] && ! grep -q "vscode.dev/tunnel\|To grant access" tunnel.log; do sleep 2; i=$((i+1)); done
fi
if ! grep -q "vscode.dev/tunnel" tunnel.log || grep -q "To grant access" tunnel.log; then
  echo
  echo "It did not connect. The message from GitHub or Microsoft is below. If it says \"rate limit\" or"
  echo "\"Too Many Requests\", wait an hour and press the button again; nothing is wrong with your container."
  echo
  exec tail -n 15 tunnel.log
fi
echo
echo "Ready. In VS Code on your laptop: install the \"Remote - Tunnels\" extension, press F1,"
echo "choose \"Remote-Tunnels: Connect to Tunnel\", sign in with the same GitHub account, and pick \"$NAME\"."
echo "Or open it in a browser: https://vscode.dev/tunnel/$NAME"
echo "You can close this window; the connection stays up until this container restarts."
echo
exec tail -n 15 -f tunnel.log
