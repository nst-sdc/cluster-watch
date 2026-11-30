import os, subprocess, sys, time
HOURS, HOLD_GB = float(sys.argv[1]), float(sys.argv[2])
import torch
print("START gpu burn: torch %s, cuda %s, card %s, %.1f hours, holding %.0f GB" % (torch.__version__, torch.version.cuda, torch.cuda.get_device_name(0), HOURS, HOLD_GB), flush=True)
d = torch.device("cuda")
hold = [torch.empty(int(1 << 30), dtype=torch.uint8, device=d).fill_(1) for _ in range(int(HOLD_GB))]   # memory really held
a, b = torch.randn(8192, 8192, device=d, dtype=torch.float16), torch.randn(8192, 8192, device=d, dtype=torch.float16)
ref = float((a[:64, :64].float() @ b[:64, :64].float()).sum())
end, t, n, total, mins, bad = time.time() + HOURS * 3600, time.time(), 0, 0, 0, 0
def smi():
    try: return subprocess.run(["nvidia-smi", "--query-gpu=temperature.gpu,power.draw,utilization.gpu,memory.used", "--format=csv,noheader"], capture_output=True, text=True, timeout=20).stdout.strip()
    except Exception as e: return "nvidia-smi failed: %s" % e
while time.time() < end:
    c = a @ b; n += 1
    if n % 50 == 0: torch.cuda.synchronize()
    if time.time() - t >= 60:
        torch.cuda.synchronize(); mins += 1; total += n
        chk = float((a[:64, :64].float() @ b[:64, :64].float()).sum())
        if abs(chk - ref) > 1e-3 * max(1.0, abs(ref)): bad += 1               # the same sum must come out every time
        if mins % 5 == 0 or bad: print("%s minute %d: %d matrix products in the last minute | held %.1f GB | temp, power, busy, used: %s | wrong results so far: %d" % (time.strftime("%H:%M:%S"), mins, n, torch.cuda.memory_allocated() / 2**30, smi(), bad), flush=True)
        n, t = 0, time.time()
print("DONE gpu burn: %d minutes, %d matrix products, average %.0f per minute, wrong results: %d" % (mins, total, total / max(mins, 1), bad), flush=True)
sys.exit(1 if bad else 0)
