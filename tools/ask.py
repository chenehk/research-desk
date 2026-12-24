#!/usr/bin/env python3
"""Send a message to another Research Desk agent.

    python3 tools/ask.py <agent> "<message>" [--fyi]   agent: builder | compute | <project> | <project>/rq<N> | <project>/<work-id>
                                                       --fyi: a request that needs no reply (the answer is not sent back)
    python3 tools/ask.py --list

Run by an agent during its turn: the desk sets DESK_AGENT (who is sending) and DESK_DEPTH (hops so
far in this chain). Returns at once; the reply arrives later in the sender's chat as a new message.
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
        with urllib.request.urlopen(req, timeout=20) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        return json.loads(e.read() or b"{}")


def main():
    if len(sys.argv) >= 2 and sys.argv[1] == "--list":
        projects = json.loads(urllib.request.urlopen(URL + "/api/projects", timeout=10).read())
        print("builder\ncompute\n" + "\n".join(p["name"] for p in projects))
        return 0
    if len(sys.argv) < 3:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    frm = os.environ.get("DESK_AGENT")
    if not frm:
        print("DESK_AGENT is not set: only agents started by Research Desk can send messages.", file=sys.stderr)
        return 2
    args = [x for x in sys.argv[1:] if x != "--fyi"]
    r = post("/api/agent_msg", {"from": frm, "to": args[0], "text": " ".join(args[1:]), "fyi": "--fyi" in sys.argv,
                                "depth": int(os.environ.get("DESK_DEPTH", "0") or 0)})
    if r.get("error"):
        print("Not sent: " + r["error"], file=sys.stderr)
        return 1
    print(r.get("note") or json.dumps(r))
    return 0


if __name__ == "__main__":
    sys.exit(main())
