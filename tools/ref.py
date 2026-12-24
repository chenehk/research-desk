#!/usr/bin/env python3
"""A project's references (projects/<p>/references.json, the References tab), through the desk.

    python3 tools/ref.py <project> add <url | reading-desk-slug> --why "<what we take from it>" [--rq <id>] [--work <id>]
                                       [--section motivation|method|baseline|data|evaluation|related] [--node <tree node id>]
                                       --claim "<one sentence: the paper's main claim as it bears on this project>"
    python3 tools/ref.py <project> set <ref id> [--rq <id>] [--work <id>] [--section …] [--node …] [--why …] [--claim …]
    python3 tools/ref.py <project> list

section: the paper's role for the RQ/Op (bottom-up view); node: the literature-review tree node it belongs to (top-down).

add: for the paper behind a direction or experiment the user chose. A URL is queued on the Reading Desk (it
files the PDF and notes in a few minutes) and tagged with the project; a slug of a paper already there is tagged
at once. The entry is linked to the RQ/Op and/or work. The user marks it resolved after reading it.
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
    opts, pos, it = {}, [], iter(sys.argv[1:])
    for x in it:
        if x.startswith("--"):
            opts[x[2:]] = next(it, "")
        else:
            pos.append(x)
    if len(pos) >= 2 and pos[1] == "add" and len(pos) == 3:
        r = call("/api/ref", {"project": pos[0], "op": "add", "src": pos[2], "why": opts.get("why", ""),
                              "rq": opts.get("rq"), "work": opts.get("work"), "from": os.environ.get("DESK_AGENT", "user"),
                              "section": opts.get("section"), "node": opts.get("node"), "claim": opts.get("claim")})
    elif len(pos) == 3 and pos[1] == "set":
        r = call("/api/ref", {"project": pos[0], "op": "set", "id": pos[2], **{k: opts.get(k) for k in ("rq", "work", "section", "node", "why", "claim")}})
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
