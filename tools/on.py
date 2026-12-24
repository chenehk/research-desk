#!/usr/bin/env python3
"""Run a quick command on a cluster the way the app does (agents on the Mac or, in remote mode, on the server's node).

    python3 tools/on.py <cluster> "<command>" [--timeout 60]

Mac mode: over the shared ssh connection. Remote mode: the server's own cluster runs it in place, a relay
cluster takes one plain Slurm command (sbatch squeue sacct accounts quota scancel gpuq), Babel goes through the Mac.
Prints the output; exits with the command's code.
"""
import json, os, sys, urllib.request

URL = os.environ.get("DESK_URL", "http://127.0.0.1:8770")


def main():
    a = sys.argv[1:]
    timeout = 60
    if "--timeout" in a:
        i = a.index("--timeout")
        timeout = int(a[i + 1])
        del a[i:i + 2]
    if len(a) != 2:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    hdr = {"Content-Type": "application/json"}
    if os.environ.get("DESK_TOKEN"):
        hdr["X-Desk-Token"] = os.environ["DESK_TOKEN"]
    req = urllib.request.Request(URL + "/api/on", data=json.dumps({"cluster": a[0], "cmd": a[1], "timeout": timeout}).encode(), headers=hdr)
    try:
        r = json.loads(urllib.request.urlopen(req, timeout=timeout + 150).read())
    except Exception as e:
        print(f"on.py: the app did not answer ({e})", file=sys.stderr)
        return 1
    if r.get("error"):
        print(r["error"], file=sys.stderr)
        return 1
    sys.stdout.write(r.get("out") or "")
    sys.stderr.write(r.get("err") or "")
    return int(r.get("rc") or 0)


if __name__ == "__main__":
    sys.exit(main())
