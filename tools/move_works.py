#!/usr/bin/env python3
"""Move works from the old papers/<p>/explorations folders into the project clone (see core.move_work).

    python3 tools/move_works.py <project> [work-id ...]          dry run: what would be copied, what holds
    python3 tools/move_works.py <project> [work-id ...] --go     do it (works that hold are skipped)
"""
import json, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "server"))
import core  # noqa: E402

a = [x for x in sys.argv[1:] if x != "--go"]
if not a:
    print(__doc__.strip()); sys.exit(2)
proj, ids, go = a[0], a[1:], "--go" in sys.argv
ids = ids or [w["id"] for w in core.load_works(proj)]
for wid in ids:
    r = core.move_work(proj, wid, go=go)
    hold = "; ".join(r.get("hold") or [])
    state = "MOVED" if r.get("moved") else ("HOLD: " + hold if hold else ("error: " + r["error"] if r.get("error") else "ready"))
    print(f"{wid:40s} {r.get('files', '?'):>4} files {r.get('size_kb', '?'):>6} KB  {state}")
    for p in r.get("old_path_refs") or []:
        print(f"{'':40s} names the old path: {p}")
    if r.get("moved"):
        print(f"{'':40s} -> {r['to']}  clone sync: {r['cluster_sync'].get('ok')}  mac sync: {r['mac_sync'].get('ok')}")
