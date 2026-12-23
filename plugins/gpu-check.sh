# Runs inside the student's own container when they press "Check the GPU". Only reads; changes nothing.
if command -v nvidia-smi >/dev/null 2>&1 && nvidia-smi >/dev/null 2>&1; then
  nvidia-smi --query-gpu=name,memory.total,memory.used,utilization.gpu --format=csv 2>/dev/null || nvidia-smi
else
  echo "This container has no GPU."
  echo "Start it with a GPU share (after a GPU request is approved), or use: ssh gpu.<cluster>"
  exit 0
fi
echo
checked=""
for py in /data/venv/bin/python python3; do
  { [ -x "$py" ] || command -v "$py" >/dev/null 2>&1; } || continue
  "$py" -c "import torch" >/dev/null 2>&1 || continue
  checked=1
  "$py" - <<'PY'
import torch
ok = torch.cuda.is_available()
print("PyTorch %s: %s" % (torch.__version__, ("sees " + torch.cuda.get_device_name(0)) if ok else "cannot see the GPU"))
if ok:
    x = torch.randn(2048, 2048, device="cuda"); (x @ x).sum().item()
    print("A small test calculation on the GPU worked.")
PY
  break
done
[ -n "$checked" ] || echo "PyTorch is not installed here, so it was not checked. Install it with: pip install torch"
