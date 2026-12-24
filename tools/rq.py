#!/usr/bin/env python3
"""Change a project's research questions (rqs.json) through the desk, so edits never clobber each other.

    python3 tools/rq.py <project> list
    python3 tools/rq.py <project> new "<question>" [--idea] [--in <rq-or-op>] [--from "<source>"] [--notes "<text>"]
        (--idea --in rq1: an idea for a new work inside rq1, rather than a new RQ)
    python3 tools/rq.py <project> set <rq> [--question ...] [--status idea|open|dropped] [--notes ...]
    python3 tools/rq.py <project> draft <rq> "<proposed conclusion, with the table it rests on>"
    python3 tools/rq.py <project> attach <rq> <work-id>        (detach: same form)
    python3 tools/rq.py <project> ref <rq> <paper> "<why it matters for this RQ>"
    Insights: a short list of CURRENT statements (aim for 3 or fewer per RQ/Op), one change at a time:
    python3 tools/rq.py <project> insight <rq> add "<statement + number>" [--from <work-id>]
    python3 tools/rq.py <project> insight <rq> update <n> "<new statement>" [--from <work-id>]   (old wording kept in history)
    python3 tools/rq.py <project> insight <rq> retire <n> "<why>"                                  (kept in history)
    python3 tools/rq.py <project> insights <rq>          (prints the numbered list)
    python3 tools/rq.py <project> setup <rq-or-op> data="YODAS3 German, 100 h" model="OWSM v4 base 102M" ...
        (common setup shared by its works, free-form keys; key= with nothing removes a key)

Ops (an artifact that RQ works consume: cache, kept-corpus list, training setup), ids op1, op2...:
    python3 tools/rq.py <project> new-op "<spec>" [--title "<short name>"] [--status "in progress"|done]
    python3 tools/rq.py <project> set <op> [--status "in progress"|done] [--title ...] [--question ...]
    python3 tools/rq.py <project> version <op> <path> [--commit <hash>] [--label v2]   (clears checks)
    python3 tools/rq.py <project> check <op> <name> pass|fail ["<note>"]
    python3 tools/rq.py <project> cost <op> [--wall 6h] [--cpu 2k core-h] [--disk 1.2T] [--gpu ...]
    python3 tools/rq.py <project> consume <op> <rq-or-work> [--version v2]    (unconsume: same form)
    attach / detach / ref work for Ops too.

Only the user concludes an RQ (from the page); agents write a draft. Ops have no conclusion.
"""
import json, os, sys, urllib.request, urllib.error

URL = os.environ.get("DESK_URL", "http://127.0.0.1:8770")
if os.environ.get("DESK_TOKEN"):  # remote mode: the server wants its token on every request
    _op = urllib.request.build_opener()
    _op.addheaders = [("X-Desk-Token", os.environ["DESK_TOKEN"])]
    urllib.request.install_opener(_op)


def call(body):
    req = urllib.request.Request(URL + "/api/rq", data=json.dumps({**body, "from_agent": True}).encode(),
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        return json.loads(e.read() or b"{}")


def opts(args):
    out, pos, i = {}, [], 0
    while i < len(args):
        if args[i].startswith("--") and args[i] != "--idea":
            out[args[i][2:]] = args[i + 1]; i += 2
        elif args[i] == "--idea":
            out["status"] = "idea"; i += 1
        else:
            pos.append(args[i]); i += 1
    return pos, out


def main():
    a = sys.argv[1:]
    if len(a) < 2:
        print(__doc__.strip(), file=sys.stderr); return 2
    proj, op, rest = a[0], a[1], a[2:]
    if op == "list":
        p = json.loads(urllib.request.urlopen(f"{URL}/api/project/{proj}", timeout=20).read())
        for r in p.get("rqs", []):
            extra = ""
            if r.get("type") == "op":
                v = r.get("version") or {}
                extra = f"\tversion: {v.get('label', '-')} {v.get('path', '')}\tconsumers: {', '.join(c['id'] + '@' + c['version'] for c in r.get('consumers', [])) or '-'}"
            print(f"{r['id']}\t{r['status']}\t{r.get('title') or r['question']}\tworks: {', '.join(r.get('works', [])) or '-'}{extra}")
        return 0
    pos, o = opts(rest)
    body = {"project": proj, "op": op}
    if op == "new":
        body.update(question=pos[0] if pos else "", source=o.get("from", ""), notes=o.get("notes", ""), status=o.get("status", "open"),
                    parent=o.get("in", ""))
    elif op == "new-op":
        body.update(op="new", type="op", question=pos[0] if pos else "", title=o.get("title", ""), notes=o.get("notes", ""),
                    status=o.get("status", "in progress"))
    elif op == "version":
        body.update(id=pos[0], path=pos[1] if len(pos) > 1 else "", commit=o.get("commit", ""), label=o.get("label", ""))
    elif op == "check":
        body.update(id=pos[0], name=pos[1], ok=pos[2] if len(pos) > 2 else "", note=" ".join(pos[3:]))
    elif op == "cost":
        body.update(id=pos[0], **{k: v for k, v in o.items() if k in ("wall", "cpu", "disk", "gpu")})
    elif op in ("consume", "unconsume"):
        body.update(id=pos[0], consumer=pos[1], version=o.get("version", ""))
    elif op == "set":
        body.update(id=pos[0], **{k: v for k, v in o.items() if k in ("question", "status", "notes", "title")},
                    **({"parent": o["in"]} if "in" in o else {}))
    elif op == "draft":
        body.update(id=pos[0], text=" ".join(pos[1:]))
    elif op in ("attach", "detach"):
        body.update(id=pos[0], work=pos[1])
    elif op == "ref":
        body.update(id=pos[0], paper=pos[1], why=" ".join(pos[2:]))
    elif op == "note":  # old form: same as insight add
        body.update(id=pos[0], text=" ".join(pos[1:]), source=o.get("from", ""))
    elif op == "insight":
        act = pos[1] if len(pos) > 1 else ""
        body.update(op="insight", id=pos[0], action=act, source=o.get("from", ""))
        if act == "add":
            body.update(text=" ".join(pos[2:]))
        else:
            body.update(n=pos[2] if len(pos) > 2 else "", text=" ".join(pos[3:]))
    elif op == "insights":
        p = json.loads(urllib.request.urlopen(f"{URL}/api/project/{proj}", timeout=20).read())
        r = next((x for x in p.get("rqs", []) if x["id"] == pos[0]), None)
        if not r:
            print("no such RQ/Op", file=sys.stderr); return 1
        for i, x in enumerate(r.get("insights") or [], 1):
            print(f"{i}. {x['text']}" + (f"  [{', '.join(x.get('from') or [])}]" if x.get("from") else ""))
        return 0
    elif op == "setup":
        body.update(id=pos[0], items=dict(x.split("=", 1) for x in pos[1:] if "=" in x))
    else:
        print(__doc__.strip(), file=sys.stderr); return 2
    r = call(body)
    if r.get("error"):
        print("Not done: " + r["error"], file=sys.stderr); return 1
    print(f"{r['id']} ({r['status']}): {r.get('title') or r['question']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
