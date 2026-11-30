import hashlib, multiprocessing as mp, os, sys, time
HOURS, PROCS = float(sys.argv[1]), int(sys.argv[2])
def work(q, end):
    block, n, t = os.urandom(1 << 20), 0, time.time()
    while time.time() < end:
        hashlib.sha256(block).digest(); n += 1
        if time.time() - t >= 60: q.put(n); n, t = 0, time.time()
if __name__ == "__main__":
    end = time.time() + HOURS * 3600; q = mp.Queue()
    ballast = bytearray(1200 << 20)                      # 1.2 GiB of memory really held
    for i in range(0, len(ballast), 4096): ballast[i] = 1
    ps = [mp.Process(target=work, args=(q, end), daemon=True) for _ in range(PROCS)]; [p.start() for p in ps]
    t0, total, mins = time.time(), 0, 0
    print("START cpu burn: %d processes, %.1f hours, host %s" % (PROCS, HOURS, os.uname().nodename), flush=True)
    while time.time() < end:
        time.sleep(60); n = 0
        while not q.empty(): n += q.get()
        total += n; mins += 1
        if mins % 5 == 0: print("%s minute %d: %d MB hashed in the last minute, %d alive" % (time.strftime("%H:%M:%S"), mins, n, sum(p.is_alive() for p in ps)), flush=True)
    print("DONE cpu burn: %.2f hours, %d MB hashed in total, average %.0f MB per minute" % ((time.time() - t0) / 3600, total, total / max(mins, 1)), flush=True)
