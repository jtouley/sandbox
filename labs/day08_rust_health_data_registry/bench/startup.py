"""Time an MCP server's start: spawn it, send initialize, and time the first answer; then list its
tools.

    python3 startup.py <name> <runs> -- <command...>

Prints {"measure": name, "runs", "median_s", "min_s", "tools"}: the time from spawn to the
initialize answer on stdio, which is what a client waits for. Standard library only."""

import json
import statistics
import subprocess
import sys
import time

INIT = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "bench", "version": "0"},
    },
}


def once(cmd):
    t = time.perf_counter()
    p = subprocess.Popen(
        cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True
    )
    p.stdin.write(json.dumps(INIT) + "\n")
    p.stdin.flush()
    first = json.loads(p.stdout.readline())
    elapsed = time.perf_counter() - t
    assert first.get("id") == 1 and "result" in first, first
    p.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
    p.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}) + "\n")
    p.stdin.flush()
    tools = None
    while tools is None:
        msg = json.loads(p.stdout.readline())
        if msg.get("id") == 2:
            tools = len(msg["result"]["tools"])
    p.stdin.close()
    p.wait(timeout=30)
    return elapsed, tools


def main():
    name, runs, cmd = sys.argv[1], int(sys.argv[2]), sys.argv[sys.argv.index("--") + 1 :]
    times, tools = [], None
    for _ in range(runs):
        t, tools = once(cmd)
        times.append(t)
    print(
        json.dumps(
            {
                "measure": name,
                "runs": runs,
                "median_s": round(statistics.median(times), 3),
                "min_s": round(min(times), 3),
                "tools": tools,
            }
        )
    )


if __name__ == "__main__":
    main()
