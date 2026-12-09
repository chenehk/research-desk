#!/usr/bin/env python3
"""Publish a clean public copy of this app (git-tracked files only) to the public GitHub repo.

    python3 tools/publish.py            build, check, commit and push the public copy
    python3 tools/publish.py --check    build and check only (prints what would be published)

Settings come from config/site.json -> "public" (never committed):
  repo, dir     the public GitHub repo and its local clone (created on first run, public)
  author        commit author for the public copy (a GitHub no-reply address)
  exclude       tracked paths that stay private (prefixes)
  replace       [old, new] pairs applied to every published text file (personal paths, names)
  private       strings that must not appear anywhere in the copy; publishing stops if one does
The public copy has its own history: one commit per sync, pointing at nothing private.
"""
import json, os, shutil, subprocess, sys, tempfile

APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def run(args, cwd=None, check=True):
    r = subprocess.run(args, cwd=cwd, capture_output=True, text=True)
    if check and r.returncode != 0:
        sys.exit(f"failed: {' '.join(args)}\n{r.stderr or r.stdout}")
    return r.stdout.strip()


def scrub(text, pairs):
    for old, new in pairs:
        text = text.replace(old, new)
    return text


def build(cfg):
    pub = cfg["public"]
    files = run(["git", "ls-files"], cwd=APP).splitlines()
    files = [f for f in files if not any(f == x or f.startswith(x.rstrip("/") + "/") for x in pub.get("exclude", []))]
    out = tempfile.mkdtemp(prefix="desk-public-")
    for f in files:
        src, dst = os.path.join(APP, f), os.path.join(out, f)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        try:
            text = open(src, encoding="utf-8").read()
        except UnicodeDecodeError:
            shutil.copy2(src, dst)
            continue
        open(dst, "w", encoding="utf-8").write(scrub(text, pub.get("replace", [])))
        shutil.copymode(src, dst)
    # an example cluster config in place of the private one
    cl = os.path.join(APP, "config", "clusters.json")
    if os.path.exists(cl):
        os.makedirs(os.path.join(out, "config"), exist_ok=True)
        open(os.path.join(out, "config", "clusters.example.json"), "w").write(scrub(open(cl).read(), pub.get("replace", [])))
    readme = ("# Research Desk\n\nA local project manager for research that runs on several Slurm clusters: one page, a small "
              "Python server (standard library only) and Claude Code agents (orchestrator, RQ chats, workers on the clusters, "
              "compute, builder).\n\nCopy `config/site.example.json` to `config/site.json` and `config/clusters.example.json` "
              "to `config/clusters.json`, fill in your details, then `./desk.sh start`. How it fits together: "
              "[`docs/STRUCTURE.md`](docs/STRUCTURE.md).\n\n---\n\n")
    open(os.path.join(out, "README.md"), "w").write(readme + scrub(open(os.path.join(APP, "CLAUDE.md")).read(), pub.get("replace", [])))
    return out


def check(out, cfg):
    bad = []
    for root, _, fs in os.walk(out):
        for f in fs:
            p = os.path.join(root, f)
            try:
                text = open(p, encoding="utf-8").read()
            except UnicodeDecodeError:
                continue
            for s in cfg["public"].get("private", []):
                if s in text:
                    bad.append(f"{os.path.relpath(p, out)}: contains {s!r}")
    return bad


def main():
    cfg = json.load(open(os.path.join(APP, "config", "site.json")))
    pub = cfg["public"]
    out = build(cfg)
    bad = check(out, cfg)
    if bad:
        shutil.rmtree(out)
        sys.exit("Not published: private details found\n  " + "\n  ".join(bad))
    n = sum(len(fs) for _, _, fs in os.walk(out))
    if "--check" in sys.argv:
        print(f"OK: {n} files would be published from {out}")
        return
    d = pub["dir"]
    if not os.path.isdir(os.path.join(d, ".git")):
        os.makedirs(d, exist_ok=True)
        run(["git", "init", "-q", "-b", "main"], cwd=d)
        if subprocess.run(["gh", "repo", "view", pub["repo"]], capture_output=True).returncode != 0:
            run(["gh", "repo", "create", pub["repo"], "--public", "--description",
                 "Research Desk: a local manager for research across Slurm clusters, run by Claude Code agents"])
        run(["git", "remote", "add", "origin", f"git@github.com:{pub['repo']}.git"], cwd=d)
    for e in os.listdir(d):  # replace the working tree with the new build, keep .git
        if e != ".git":
            p = os.path.join(d, e)
            shutil.rmtree(p) if os.path.isdir(p) else os.remove(p)
    for e in os.listdir(out):
        s = os.path.join(out, e)
        (shutil.copytree if os.path.isdir(s) else shutil.copy2)(s, os.path.join(d, e))
    shutil.rmtree(out)
    run(["git", "add", "-A"], cwd=d)
    if subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=d).returncode == 0:
        print("Public copy already up to date.")
        return
    subject = run(["git", "log", "-1", "--format=%s"], cwd=APP)
    name, email = pub["author"].rsplit("<", 1)
    env = dict(os.environ, GIT_AUTHOR_NAME=name.strip(), GIT_AUTHOR_EMAIL=email.rstrip(">"),
               GIT_COMMITTER_NAME=name.strip(), GIT_COMMITTER_EMAIL=email.rstrip(">"))
    r = subprocess.run(["git", "commit", "-q", "-m", subject], cwd=d, env=env, capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit(r.stderr)
    run(["git", "push", "-q", "-u", "origin", "main"], cwd=d)
    print(f"Published {n} files to https://github.com/{pub['repo']} ({run(['git', 'rev-parse', '--short', 'HEAD'], cwd=d)})")


if __name__ == "__main__":
    main()
