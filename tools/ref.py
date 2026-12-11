#!/usr/bin/env python3
"""A project's references (projects/<p>/references.json, the References tab), through the desk.

    python3 tools/ref.py <project> add <url | reading-desk-slug> --why "<what we take from it>" [--rq <id>] [--work <id>]
    python3 tools/ref.py <project> list

add: for the paper behind a direction or experiment the user chose. A URL is queued on the Reading Desk (it
files the PDF and notes in a few minutes) and tagged with the project; a slug of a paper already there is tagged
at once. The entry is linked to the RQ/Op and/or work. The user marks it resolved after reading it.
"""
import json, os, sys, urllib.request, urllib.error

URL = os.environ.get("DESK_URL", "http://127.0.0.1:8770")


def call(path, body=None):
    req = urllib.request.Request(URL + path, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"})
    try:
        return json.loads(urllib.request.urlopen(req, timeout=60).read())
    except urllib.error.HTTPError as e:
        return json.loads(e.read() or b"{}")


def main():
    opts, pos, it = {}, [], iter(sys.argv[1:])
    for x in it:
        if x.startswith("--"):
            opts[x[2:]] = next(it, "")
        else:
            pos.append(x)
    if len(pos) >= 2 and pos[1] == "add" and len(pos) == 3:
        r = call("/api/ref", {"project": pos[0], "op": "add", "src": pos[2], "why": opts.get("why", ""),
                              "rq": opts.get("rq"), "work": opts.get("work"), "from": os.environ.get("DESK_AGENT", "user")})
    elif len(pos) == 2 and pos[1] == "list":
        r = call(f"/api/refs?project={pos[0]}")
    else:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    if isinstance(r, dict) and r.get("error"):
        print("Not done: " + r["error"], file=sys.stderr)
        return 1
    print(json.dumps(r, indent=1, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
