"""Run one command and report its wall time and peak memory (max RSS of the child), as JSON on
stderr.

    python3 measure.py <label> -- <command...>

Standard library only (resource.getrusage), so it works where /usr/bin/time is not installed. The
command's own stdout and stderr pass through."""

import json
import resource
import subprocess
import sys
import time

label = sys.argv[1]
cmd = sys.argv[sys.argv.index("--") + 1 :]
start = time.perf_counter()
code = subprocess.call(cmd)
wall = time.perf_counter() - start
rss_kb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
print(
    json.dumps(
        {
            "measure": label,
            "wall_s": round(wall, 3),
            "max_rss_mb": round(rss_kb / 1024, 1),
            "exit": code,
        }
    ),
    file=sys.stderr,
)
sys.exit(code)
