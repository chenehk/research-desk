#!/usr/bin/env python3
"""Move the Research Desk between the Mac and a cluster (remote mode).

    python3 tools/migrate.py to-delta [--dry]   Mac -> <remote dir>/server/app on the cluster
    python3 tools/migrate.py to-mac [--dry]     back again

Copies the app repo with its state (local/: chats, sessions, settings; config/; projects/), the Claude Code
sessions of the agents that run with the app (~/.claude/projects/<slug of the app path>*, renamed for the new
path so --resume finds them) and, to the cluster, a read-only copy of ~/Readings without PDFs.
Both servers must be stopped: the Mac one (`./desk.sh stop`) and the cluster's server job (ask compute).
to-delta writes local/remote_active, so `./desk.sh` connects to the cluster instead of starting a Mac server;
to-mac removes it. Not copied: local/devtools, logs, pid files, the server token, .DS_Store.
Settings: config/site.json "remote" (ssh_host, dir, readings).
"""
import os, re, shlex, socket, subprocess, sys, time

APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(APP, "server"))
import core  # noqa: E402

EXCLUDE = ["local/devtools/", "local/remote.pid", "local/remote.log", "local/server.log", "local/restart.log",
           "local/remote_active", "local/remote_token", ".DS_Store", "*.sock", "__pycache__/"]
CLAUDE = os.path.expanduser("~/.claude/projects")


def slug(path):
    return re.sub(r"[^A-Za-z0-9]", "-", path)


def run(args, dry=False, check=True):
    print("  $", " ".join(shlex.quote(a) for a in args))
    r = subprocess.run(args, capture_output=True, text=True)
    if r.stdout.strip():
        print("   ", r.stdout.strip()[-2000:].replace("\n", "\n    "))
    if check and r.returncode != 0:
        sys.exit(f"failed ({r.returncode}): {r.stderr.strip()[:500]}")
    return r


def rssh(host, cmd):
    return subprocess.run(["ssh", "-o", "BatchMode=yes", host, cmd], capture_output=True, text=True, timeout=60)


def mac_server_running():
    try:
        with socket.create_connection(("127.0.0.1", 8770), timeout=1):
            return True
    except OSError:
        return False


def remote_server_job(host, d):
    r = rssh(host, f"read -r n j t < {shlex.quote(d)}/server/node 2>/dev/null && squeue -h -j $j -o %T 2>/dev/null")
    return r.stdout.strip()


def main():
    a = sys.argv[1:]
    if not a or a[0] not in ("to-delta", "to-mac"):
        print(__doc__.strip())
        return 2
    dry = "--dry" in a
    r = core.site().get("remote") or {}
    host, d = r.get("ssh_host"), r.get("dir")
    if not host or not d:
        sys.exit('config/site.json needs "remote": {"ssh_host": …, "dir": …}')
    if not core.master_ok(host):
        sys.exit(f"no shared connection to {host}: log in first (ssh {host})")
    rapp = f"{d.rstrip('/')}/server/app"
    rhome = rssh(host, "echo $HOME").stdout.strip()
    if mac_server_running():
        sys.exit("something is serving localhost:8770 (the Mac server or the remote proxy): `./desk.sh stop` "
                 "(or `./desk.sh remote off`) first")
    job = remote_server_job(host, d)
    if job:
        sys.exit(f"the server job on {host} is {job}: ask compute to stop it first, so nothing changes while copying")
    excl = sum((["--exclude", e] for e in EXCLUDE), [])
    n = ["-n"] if dry else []
    # the agents' Claude Code sessions: every session folder of the app path and the folders under it
    mine = slug(APP)
    if a[0] == "to-delta":
        print(f"App + state -> {host}:{rapp}")
        rssh(host, f"mkdir -p {shlex.quote(rapp)}")
        run(["rsync", "-a", "--delete", *n, *excl, APP + "/", f"{host}:{rapp}/"])
        if not dry:
            rssh(host, f"chmod -R go-rwx {shlex.quote(rapp)}")
        print("Claude Code sessions")
        for name in sorted(os.listdir(CLAUDE)) if os.path.isdir(CLAUDE) else []:
            if name == mine or name.startswith(mine + "-"):
                dest = slug(rapp) + name[len(mine):]
                rssh(host, f"mkdir -p {shlex.quote(rhome)}/.claude/projects/{shlex.quote(dest)}")
                run(["rsync", "-a", *n, os.path.join(CLAUDE, name) + "/", f"{host}:{rhome}/.claude/projects/{dest}/"])
        rd, src = r.get("readings"), os.path.expanduser("~/Readings")
        if rd and os.path.isdir(src):
            print("Reading Desk copy (read-only, no PDFs)")
            rssh(host, f"mkdir -p {shlex.quote(rd)}")
            run(["rsync", "-a", "--delete", *n, "--exclude", "*.pdf", "--exclude", ".git", "--exclude", "node_modules", src + "/", f"{host}:{rd}/"])
            if not dry:
                rssh(host, f"chmod -R go-rwx {shlex.quote(rd)}")
        if not dry:
            open(os.path.join(APP, "local", "remote_active"), "w").write(time.strftime("%Y-%m-%d %H:%M") + f" {host}:{rapp}\n")
        print("\nDone." + ("" if dry else " Next: compute starts the relay and the server job; then `./desk.sh` connects."))
    else:
        print(f"App + state <- {host}:{rapp}")
        run(["rsync", "-a", "--delete", *n, *excl, f"{host}:{rapp}/", APP + "/"])
        print("Claude Code sessions")
        theirs = slug(rapp)
        ls = rssh(host, f"ls -1 {shlex.quote(rhome)}/.claude/projects").stdout.split()
        for name in ls:
            if name == theirs or name.startswith(theirs + "-"):
                dest = mine + name[len(theirs):]
                os.makedirs(os.path.join(CLAUDE, dest), exist_ok=True)
                run(["rsync", "-a", *n, f"{host}:{rhome}/.claude/projects/{name}/", os.path.join(CLAUDE, dest) + "/"])
        if not dry:
            try:
                os.remove(os.path.join(APP, "local", "remote_active"))
            except OSError:
                pass
        print("\nDone." + ("" if dry else " `./desk.sh` starts the Mac server again."))


if __name__ == "__main__":
    sys.exit(main())
