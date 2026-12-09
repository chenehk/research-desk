#!/usr/bin/env python3
"""Work-level operations, through the desk.

    python3 tools/work.py <project> merge <from-work> <into-work> [--dry]

merge: <into>'s worker has already merged <from>'s report and results. This retires <from>: status 'merged'
with merged_into, detached from its RQ/Op (it then shows folded into <into> on Works), its chat archived and
its agent session dropped (it is never resumed). Its folder stays as history. Refused while <from>'s worker is
mid-turn or <from> has jobs in the queue. --dry only shows what would happen.
"""
import json, os, sys, urllib.request, urllib.error

URL = os.environ.get("DESK_URL", "http://127.0.0.1:8770")


def main():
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
