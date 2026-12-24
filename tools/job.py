#!/usr/bin/env python3
"""The app's list of work jobs (local/jobs.json), through the desk.

    python3 tools/job.py add <cluster> <slurm_id> --work <project>/<work-id> [--name "<short>"] [--report "<what to check>"]
    python3 tools/job.py done <cluster> <slurm_id>       you already checked it ended and told the worker: no message
    python3 tools/job.py list [<project>[/<work-id>]]

add: right after sbatch, for every job that belongs to a work (array jobs: the base id). The Works page then
shows the work as Running while the job is queued, and when it leaves the queue the app asks sacct how it ended
and wakes the worker with the result (an array as one job; all of a work's jobs ending together in one message).
done: only when the job's end was already checked and reported to the worker (e.g. the user asked you to check).
"""
import json, os, sys, urllib.request, urllib.error

URL = os.environ.get("DESK_URL", "http://127.0.0.1:8770")
if os.environ.get("DESK_TOKEN"):  # remote mode: the server wants its token on every request
    _op = urllib.request.build_opener()
    _op.addheaders = [("X-Desk-Token", os.environ["DESK_TOKEN"])]
    urllib.request.install_opener(_op)


def call(path, body=None):
    req = urllib.request.Request(URL + path, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"})
    try:
        return json.loads(urllib.request.urlopen(req, timeout=60).read())
    except urllib.error.HTTPError as e:
        return json.loads(e.read() or b"{}")


def main():
    a = sys.argv[1:]
    opts, pos, it = {}, [], iter(a)
    for x in it:
        if x.startswith("--"):
            opts[x[2:]] = next(it, "")
        else:
            pos.append(x)
    by = os.environ.get("DESK_AGENT", "")
    if pos[:1] == ["add"] and len(pos) == 3 and opts.get("work"):
        r = call("/api/job", {"cluster": pos[1], "id": pos[2], "work": opts["work"], "name": opts.get("name", ""),
                              "report": opts.get("report", ""), "by": by})
    elif pos[:1] == ["done"] and len(pos) == 3:
        r = call("/api/job", {"op": "done", "cluster": pos[1], "id": pos[2], "by": by})
    elif pos[:1] == ["list"]:
        want = pos[1] if len(pos) > 1 else ""
        r = [j for j in call("/api/jobs") if not want or f"{j.get('project')}/{j.get('work')}".startswith(want)]
    else:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    if isinstance(r, dict) and r.get("error"):
        print("Not done: " + r["error"], file=sys.stderr)
        return 1
    print(json.dumps(r, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
