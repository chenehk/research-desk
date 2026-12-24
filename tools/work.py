#!/usr/bin/env python3
"""Work-level operations, through the desk.

    python3 tools/work.py <project> new <slug> --short "<2-4 words>" --in <rq|op> [--on delta|babel]
                         [--title "…"] [--question "…"] [--kind pr] [--cwd <dir the session must run in>]
                         [--plan '<json>' | --plan @plan.json]   (experiment plan; see the plan template)
    python3 tools/work.py <project> merge <from-work> <into-work> [--dry]

new: the only way to start a work. Makes <clone>/works/exp-NNN-<slug>/ (work.json, scripts/) in the project
clone on that cluster, pushes it, pulls it on the Mac and attaches it to the RQ/Op. Never create work folders
by hand, and never under papers/<project>/explorations/. --cwd only when the worker must run in another
directory (e.g. an espnet worktree); its folder stays in the clone.

merge: <into>'s worker has already merged <from>'s report and results. This retires <from>: status 'merged'
with merged_into, detached from its RQ/Op (it then no longer appears on the project pages), its chat archived and
its agent session dropped (it is never resumed). Its folder stays as history. Refused while <from>'s worker is
mid-turn or <from> has jobs in the queue. --dry only shows what would happen.
"""
import json, os, sys, urllib.request, urllib.error

URL = os.environ.get("DESK_URL", "http://127.0.0.1:8770")
if os.environ.get("DESK_TOKEN"):  # remote mode: the server wants its token on every request
    _op = urllib.request.build_opener()
    _op.addheaders = [("X-Desk-Token", os.environ["DESK_TOKEN"])]
    urllib.request.install_opener(_op)


def post(path, body):
    req = urllib.request.Request(URL + path, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    try:
        r = json.loads(urllib.request.urlopen(req, timeout=300).read())
    except urllib.error.HTTPError as e:
        r = json.loads(e.read() or b"{}")
    if r.get("error"):
        print("Not done: " + r["error"], file=sys.stderr); return 1
    print(json.dumps(r, indent=1))
    return 0


def _plan(s):
    """--plan: a JSON object, or @file.json."""
    if not s:
        return None
    if s.startswith("@"):
        s = open(s[1:]).read()
    try:
        return json.loads(s)
    except ValueError as e:
        print(f"--plan is not valid JSON: {e}", file=sys.stderr)
        sys.exit(2)


def main():
    if len(sys.argv) > 3 and sys.argv[2] == "new":
        opts, pos, it = {}, [], iter(sys.argv[3:])
        for x in it:
            if x.startswith("--"):
                opts[x[2:]] = next(it, "")
            else:
                pos.append(x)
        if len(pos) != 1 or not opts.get("short"):
            print(__doc__.strip(), file=sys.stderr); return 2
        return post("/api/work_new", {"project": sys.argv[1], "slug": pos[0], "short": opts["short"], "rq": opts.get("in"),
                                      "where": opts.get("on", "delta"), "title": opts.get("title", ""), "question": opts.get("question", ""),
                                      "kind": opts.get("kind"), "cwd": opts.get("cwd"), "plan": _plan(opts.get("plan"))})
    a = [x for x in sys.argv[1:] if x != "--dry"]
    if len(a) != 4 or a[1] != "merge":
        print(__doc__.strip(), file=sys.stderr); return 2
    body = {"project": a[0], "from": a[2], "into": a[3], "dry": "--dry" in sys.argv}
    req = urllib.request.Request(URL + "/api/work_merge", data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    try:
        r = json.loads(urllib.request.urlopen(req, timeout=180).read())
    except urllib.error.HTTPError as e:
        r = json.loads(e.read() or b"{}")
    if r.get("error"):
        print("Not done: " + r["error"], file=sys.stderr); return 1
    print(json.dumps(r, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
