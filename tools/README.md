# Load-test programs

Two small programs for checking that a cluster holds up under real load. Each prints a line every five minutes
(work done, and for the GPU: temperature, power, memory, and whether any result came out wrong) and a final
`DONE` line, so a night's run can be read back from the job's output.

    python cpuburn.py <hours> <processes>
    python gpuburn.py <hours> <GB of GPU memory to hold>     # needs PyTorch with CUDA

Start them from the dashboard as ordinary jobs, for example with this command in a `python:3.12-slim` job:

    python -c "import urllib.request as u; u.urlretrieve('https://raw.githubusercontent.com/saiudayagiri/cluster-watch/main/tools/cpuburn.py','/tmp/b.py')" && python /tmp/b.py 8 4
