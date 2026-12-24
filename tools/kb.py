#!/usr/bin/env python3
"""The shared knowledge base (knowledge/kb.json), through the desk.

    python3 tools/kb.py add <topic> "<fact>" [--scope all|project:<p>|cluster:<c>]
    python3 tools/kb.py update <id> "<new text>" [--topic <t>] [--scope <s>]
    python3 tools/kb.py show <id>
    python3 tools/kb.py list [<topic>]
    python3 tools/kb.py delete <id>          (only to remove a wrong or duplicate entry you added)

One or two lines per fact: paths, cluster quirks, conventions, pitfalls another agent would need. Not results,
opinions or secrets. Every agent's instructions carry the entries in its scope.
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
        return json.loads(urllib.request.urlopen(req, timeout=30).read())
    except urllib.error.HTTPError as e:
        return json.loads(e.read() or b"{}")


def main():
    opts, pos, it = {}, [], iter(sys.argv[1:])
    for x in it:
        if x.startswith("--"):
            opts[x[2:]] = next(it, "")
        else:
            pos.append(x)
    me = os.environ.get("DESK_AGENT", "user")
    cmd = pos[0] if pos else ""
    if cmd == "add" and len(pos) == 3:
        r = call("/api/kb", {"op": "add", "topic": pos[1], "text": pos[2], "scope": opts.get("scope", "all"), "from": me})
    elif cmd == "update" and len(pos) == 3:
        r = call("/api/kb", {"op": "update", "id": pos[1], "text": pos[2], "topic": opts.get("topic"), "scope": opts.get("scope"), "from": me})
    elif cmd == "delete" and len(pos) == 2:
        r = call("/api/kb", {"op": "delete", "id": pos[1]})
    elif cmd in ("show", "list"):
        es = call("/api/kb")
        if cmd == "show" and len(pos) == 2:
            r = next((e for e in es if str(e["id"]) == pos[1]), {"error": f"no entry {pos[1]}"})
        else:
            r = [e for e in es if len(pos) < 2 or e["topic"] == pos[1].lower()]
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
