#!/usr/bin/env python3
"""Import a Quarto paper-runner project from a cluster into the slim local layout.

    python3 tools/import_project.py owsm_v5
    python3 tools/import_project.py contamination --host delta --src /path/to/cluster/root/papers

Read-only on the cluster: YAML is parsed there (PyYAML is not installed locally) and small files
are copied with rsync over the shared SSH connection. Nothing on the cluster is changed.

Writes projects/<name>/:
  project.json            title, source, sections, clusters
  claims.json             claims with their supporting result keys
  results.json            what is on the results page (starts with every claim's support)
  paper.md, intro.md, ideas.md, log.md, refs.bib
  works/<id>/work.json    one per exploration/experiment (kind, status, section, code, jobs)
  works/<id>/report.md    the exploration page (index.qmd)
  works/<id>/results.json, figs/*.png, runner_report.md, events.jsonl, scripts/
"""
import argparse, json, os, subprocess, sys

APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

DUMP = r'''
import json, os, sys, yaml
root = sys.argv[1]
out = {"registry": {}, "claims": {}, "files": {}}
for sub in ("explorations", "experiments"):
    p = os.path.join(root, sub, "registry.yaml")
    if os.path.exists(p):
        out["registry"][sub] = yaml.safe_load(open(p)) or {}
        for d in sorted(os.listdir(os.path.join(root, sub))):
            full = os.path.join(root, sub, d)
            if os.path.isdir(full) and d.startswith("exp-"):
                out["files"][d] = {"dir": sub, "ls": sorted(os.listdir(full))}
c = os.path.join(root, "claims.yaml")
if os.path.exists(c):
    out["claims"] = yaml.safe_load(open(c)) or {}
q = os.path.join(root, "_quarto.yml")
if os.path.exists(q):
    out["quarto"] = yaml.safe_load(open(q)) or {}
print(json.dumps(out, default=str))
'''

SCRIPT_EXT = (".py", ".sh", ".json", ".txt", ".yaml", ".yml")


def ssh(host, cmd, inp=None):
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", host, cmd], input=inp, capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit(f"ssh {host} failed: {r.stderr.strip()}")
    return r.stdout


def rsync(host, src, dst, includes):
    os.makedirs(dst, exist_ok=True)
    args = ["rsync", "-a", "--prune-empty-dirs"]
    for inc in includes:
        args += ["--include", inc]
    args += ["--exclude", "*", f"{host}:{src}/", dst + "/"]
    r = subprocess.run(args, capture_output=True, text=True)
    if r.returncode not in (0, 23, 24):
        print(f"  rsync warning ({r.returncode}): {r.stderr.strip()[:200]}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("name")
    ap.add_argument("--host", default="delta")
    ap.add_argument("--src", default=json.load(open(os.path.join(APP, "config", "site.json"))).get("papers_src", "") if os.path.exists(os.path.join(APP, "config", "site.json")) else "")
    a = ap.parse_args()
    root = f"{a.src}/{a.name}"
    dest = os.path.join(APP, "projects", a.name)
    print(f"Reading {a.host}:{root}")
    meta = json.loads(ssh(a.host, f"python3 - {root}", DUMP))

    works = []
    sections = []
    for sub, reg in meta["registry"].items():
        sections += reg.get("sections") or []
        for e in (reg.get("explorations") or reg.get("experiments") or []):
            e["_dir"] = sub
            works.append(e)
    os.makedirs(os.path.join(dest, "works"), exist_ok=True)

    # project-level files
    rsync(a.host, root, dest, ["claims.yaml", "log.md", "refs.bib", "index.qmd", "intro.qmd", "ideas.qmd"])
    for src, dst in (("index.qmd", "paper.md"), ("intro.qmd", "intro.md"), ("ideas.qmd", "ideas.md")):
        s, d = os.path.join(dest, src), os.path.join(dest, dst)
        if os.path.exists(s):
            os.replace(s, d)
    if os.path.exists(os.path.join(dest, "claims.yaml")):
        os.remove(os.path.join(dest, "claims.yaml"))

    title = ((meta.get("quarto") or {}).get("book") or {}).get("title") or a.name
    json.dump({"name": a.name, "title": title if title != "Paper title" else a.name.replace("_", " "),
               "source": {"host": a.host, "path": root, "imported": True},
               "sections": sections, "readings_tag": None},
              open(os.path.join(dest, "project.json"), "w"), indent=1)

    claims = (meta.get("claims") or {}).get("claims") or []
    json.dump(claims, open(os.path.join(dest, "claims.json"), "w"), indent=1)
    picks = []
    for c in claims:
        for s in c.get("support") or []:
            k = s.get("exploration") or s.get("experiment")
            key = s.get("key", "")
            if key.startswith("tables."):
                item = {"work": k, "key": key}
                if item not in picks:
                    picks.append(item)
    if not os.path.exists(os.path.join(dest, "results.json")):
        json.dump({"picks": picks}, open(os.path.join(dest, "results.json"), "w"), indent=1)

    for e in works:
        wid = e["id"]
        files = meta["files"].get(wid, {"ls": []})["ls"]
        wdir = os.path.join(dest, "works", wid)
        print(f"  {wid}: {e.get('status')}")
        rsync(a.host, f"{root}/{e['_dir']}/{wid}", wdir,
              ["results.json", "index.qmd", "runner_report.md", "events.jsonl", "figs/", "figs/*.png", "figs/*.svg"]
              + [f for f in files if f.endswith(SCRIPT_EXT) and f not in ("results.json",)])
        if os.path.exists(os.path.join(wdir, "index.qmd")):
            os.replace(os.path.join(wdir, "index.qmd"), os.path.join(wdir, "report.md"))
        scripts = [f for f in os.listdir(wdir) if f.endswith(SCRIPT_EXT) and f != "results.json" and f != "work.json"]
        if scripts:
            os.makedirs(os.path.join(wdir, "scripts"), exist_ok=True)
            for f in scripts:
                os.replace(os.path.join(wdir, f), os.path.join(wdir, "scripts", f))
        code = e.get("code") or {}
        work = {
            "id": wid, "title": e.get("title", wid), "question": e.get("question", ""),
            "status": e.get("status", "planned"), "section": e.get("section"),
            "kind": "experiment" if e["_dir"] == "experiments" else "exploration",
            "workspace": "espnet" if code.get("repo") and "espnet" in code.get("repo", "") else "scratch",
            "code": {"host": a.host, **code},
            "jobs": e.get("jobs") or [], "claims": e.get("claims") or [],
            "agent": {"where": a.host, "cwd": f"{root}/{e['_dir']}/{wid}", "session": None},
            "refs": [], "imported_from": f"{a.host}:{root}/{e['_dir']}/{wid}",
        }
        for k in ("workers", "reservations", "items", "reason", "lesson"):
            if k in e:
                work[k] = e[k]
        json.dump(work, open(os.path.join(wdir, "work.json"), "w"), indent=1, default=str)

    if not os.path.exists(os.path.join(dest, ".git")):
        subprocess.run(["git", "init", "-q"], cwd=dest)
    print(f"Imported {len(works)} works into {dest}")


if __name__ == "__main__":
    main()
