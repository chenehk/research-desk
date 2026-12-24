#!/usr/bin/env python3
"""The Mac side of remote mode (the Research Desk server runs in a Slurm job on Delta).

    python3 tools/remote.py up        connect: tunnel to the server's node, proxy on localhost:8770, Babel bridge
    python3 tools/remote.py down      disconnect (the server on Delta keeps running)
    python3 tools/remote.py status

`up` needs the shared ssh connection to the server's cluster (it opens a Terminal to log in if there is none).
It then runs in the background (local/remote.log):
  - tunnel: `ssh -O forward -L 127.0.0.1:8771:<node>:8770 <host>` on the shared connection; it follows the
    node file when a newer server job takes over
  - proxy on 127.0.0.1:8770: the page and links work as before; it adds the server's token to every request
  - bridge: runs what the server can't from Delta (ssh to Babel over the VPN, Terminal logins, notifications,
    Reading Desk calls) and refreshes the read-only Reading Desk copy on Delta every hour
Settings: config/site.json "remote" (cluster, ssh_host, dir, relay, relay_script, via_mac, readings).
"""
import http.client, json, os, shlex, subprocess, sys, threading, time
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(APP, "server"))
os.environ.pop("DESK_REMOTE", None)  # this is the Mac side, always
import core  # noqa: E402  (Mac mode: its ssh/master_ok/reachable/_rd are the Mac's own)

LOCAL = os.path.join(APP, "local")
PIDF = os.path.join(LOCAL, "remote.pid")
LOG = os.path.join(LOCAL, "remote.log")
STATE = {"node": None, "job": None, "token": None, "tunnel": False, "since": None, "rd_sync": None, "jobs": 0}
PORT, TPORT = 8770, 8771
HOP = {"connection", "keep-alive", "transfer-encoding", "te", "trailer", "upgrade", "proxy-authorization", "proxy-authenticate"}


def cfg():
    r = core.site().get("remote") or {}
    if not r.get("ssh_host") or not r.get("dir"):
        sys.exit('config/site.json needs "remote": {"ssh_host": …, "dir": …}')
    return r


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def rssh(cmd, timeout=30):
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", cfg()["ssh_host"], cmd], capture_output=True, text=True, timeout=timeout)
    return r.returncode, r.stdout, r.stderr


def read_server():
    d = cfg()["dir"]
    rc, out, err = rssh(f"cat {shlex.quote(d)}/server/node; echo; cat {shlex.quote(d)}/server/app/local/remote_token")
    parts = out.split()
    if rc != 0 or len(parts) < 4:
        raise RuntimeError(f"no server found on {cfg()['ssh_host']} ({(err or out).strip()[:200] or 'empty node file'})")
    return parts[0], parts[1], parts[-1]


def port_open(p):
    import socket
    try:
        with socket.create_connection(("127.0.0.1", p), timeout=1):
            return True
    except OSError:
        return False


def daemon_pid():
    try:
        pid = int(open(PIDF).read().split()[0])
        os.kill(pid, 0)
        return pid
    except (OSError, ValueError):
        return None


# ---------------------------------------------------------------- tunnel

def set_tunnel(node):
    h = cfg()["ssh_host"]
    if STATE["node"] and STATE["tunnel"]:
        subprocess.run(["ssh", "-O", "cancel", "-L", f"127.0.0.1:{TPORT}:{STATE['node']}:8770", h], capture_output=True, timeout=20)
    r = subprocess.run(["ssh", "-O", "forward", "-L", f"127.0.0.1:{TPORT}:{node}:8770", h], capture_output=True, text=True, timeout=20)
    STATE.update(node=node, tunnel=r.returncode == 0)
    log("tunnel to", node, "ok" if r.returncode == 0 else f"failed: {r.stderr.strip()}")


def tunnel_loop():
    while True:
        try:
            if not core.master_ok(cfg()["ssh_host"]):
                STATE["tunnel"] = False
            else:
                node, job, tok = read_server()
                if node != STATE["node"] or not STATE["tunnel"] or not port_open(TPORT):
                    STATE["token"] = tok
                    set_tunnel(node)
                STATE.update(job=job, token=tok)
        except Exception as e:
            log("tunnel:", e)
        time.sleep(60)


# ---------------------------------------------------------------- proxy (localhost:8770 -> tunnel, with the token)

class P(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def reply(self, code, obj):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def local(self, path):
        if path == "/api/remote_mac":
            return self.reply(200, {**{k: STATE[k] for k in ("node", "job", "tunnel", "since", "rd_sync", "jobs")},
                                    "relay_script": bool(cfg().get("relay_script"))})
        if path == "/api/remote_reconnect":
            STATE["node"] = None
            threading.Thread(target=lambda: (set_tunnel(read_server()[0])), daemon=True).start()
            return self.reply(200, {"ok": True})
        if path == "/api/remote_relay":
            s = cfg().get("relay_script")
            if not s:
                return self.reply(200, {"error": 'no "relay_script" in site.json remote'})
            rc, out, err = rssh(f"nohup bash {shlex.quote(s)} >/dev/null 2>&1 & echo started")
            return self.reply(200, {"ok": rc == 0, "note": (out or err).strip()[:200]})
        if path == "/api/remote_down":
            self.reply(200, {"ok": True, "note": "disconnected; the server on Delta keeps running"})
            threading.Thread(target=lambda: (time.sleep(0.5), down_cleanup(), os._exit(0)), daemon=True).start()
            return
        return None

    def fwd(self):
        path = self.path.split("?")[0]
        if path in ("/api/remote_mac", "/api/remote_reconnect", "/api/remote_relay", "/api/remote_down"):
            return self.local(path)
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n) if n else None
        hdr = {k: v for k, v in self.headers.items() if k.lower() not in HOP and k.lower() != "host"}
        hdr["X-Desk-Token"] = STATE["token"] or ""
        try:
            c = http.client.HTTPConnection("127.0.0.1", TPORT, timeout=600)
            c.request(self.command, self.path, body=body, headers=hdr)
            r = c.getresponse()
        except OSError as e:
            return self.reply(502, {"error": f"the Delta server is not reachable through the tunnel ({e}); "
                                             "check `python3 tools/remote.py status`"})
        self.send_response(r.status)
        length = r.getheader("Content-Length")
        for k, v in r.getheaders():
            if k.lower() not in HOP:
                self.send_header(k, v)
        if length is None:
            data = r.read()
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        else:
            self.end_headers()
            while True:
                chunk = r.read(65536)
                if not chunk:
                    break
                self.wfile.write(chunk)
        c.close()

    do_GET = do_POST = do_HEAD = fwd


# ---------------------------------------------------------------- bridge (what the server can't do from Delta)

def api(path, body, timeout=60):
    req = __import__("urllib.request").request.Request(f"http://127.0.0.1:{TPORT}{path}", data=json.dumps(body).encode(),
                                                      headers={"Content-Type": "application/json", "X-Desk-Token": STATE["token"] or ""})
    return json.loads(__import__("urllib.request").request.urlopen(req, timeout=timeout).read())


def host_cid(host):
    for cid, c in core.clusters_cfg().items():
        if host in (cid, c.get("host")):
            return cid
    return None


def handle(job):
    jid, op = job["id"], job["op"]
    STATE["jobs"] += 1
    try:
        host = job.get("host")
        if host and op in ("ssh", "stream", "login", "terminal", "close"):
            cid = host_cid(host)
            if not cid or cid not in (cfg().get("via_mac") or []):
                raise ValueError(f"{host} is not a cluster the Mac bridges for")
        if op == "ssh":
            rc, out, err = core.ssh(host, job["cmd"], timeout=job.get("timeout", 60), inp=job.get("inp"))
            return api("/api/bridge/post", {"id": jid, "rc": rc, "out": out, "err": err})
        if op == "stream":
            p = subprocess.Popen(["ssh", "-o", "BatchMode=yes", host, job["cmd"]], stdin=subprocess.PIPE,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            p.stdin.write(job.get("inp") or "")
            p.stdin.close()
            buf, last = [], time.time()
            for line in p.stdout:
                buf.append(line.rstrip("\n"))
                if time.time() - last > 1 or len(buf) > 50:
                    api("/api/bridge/post", {"id": jid, "lines": buf})
                    buf, last = [], time.time()
            p.wait()
            if buf:
                api("/api/bridge/post", {"id": jid, "lines": buf})
            return api("/api/bridge/post", {"id": jid, "rc": p.returncode, "err": p.stderr.read()})
        if op == "login":
            core.open_login(host_cid(host))
        elif op == "terminal":
            core.open_terminal(host_cid(host))
        elif op == "close":
            subprocess.run(["ssh", "-O", "exit", host], capture_output=True, timeout=20)
        elif op == "notify":
            core.notify(job.get("title", "Research Desk"), job.get("text", ""))
        elif op == "gh":  # only these two shapes: an empty private repo, or a read-only PR list
            g = [str(x) for x in job.get("args") or []]
            ok = (g[:2] == ["repo", "create"] and len(g) == 4 and g[3] == "--private") or g[:2] == ["pr", "list"]
            if not ok:
                raise ValueError("gh: only `repo create <name> --private` and `pr list …`")
            r = subprocess.run(["gh", *g], capture_output=True, text=True, timeout=job.get("timeout", 60))
            return api("/api/bridge/post", {"id": jid, "rc": r.returncode, "out": r.stdout, "err": r.stderr})
        elif op == "rd":
            return api("/api/bridge/post", {"id": jid, "rc": 0, "out": json.dumps(core._rd(job["path"], job.get("body")))})
        else:
            raise ValueError(f"unknown op {op}")
        api("/api/bridge/post", {"id": jid, "rc": 0})
    except Exception as e:
        try:
            api("/api/bridge/post", {"id": jid, "rc": 1, "err": str(e)})
        except Exception:
            pass


def bridge_loop():
    hosts = [core.clusters_cfg().get(c, {}).get("host") for c in (cfg().get("via_mac") or [])]
    hosts = [h for h in hosts if h]
    while True:
        if not (STATE["tunnel"] and STATE["token"]):
            time.sleep(5)
            continue
        status = {"masters": {h: core.master_ok(h) for h in hosts}, "reach": {h: core.reachable(h) for h in hosts}}
        try:
            for job in api("/api/bridge/take", {"status": status, "wait": 25}, timeout=60).get("jobs") or []:
                threading.Thread(target=handle, args=(job,), daemon=True).start()
        except Exception as e:
            log("bridge:", e)
            time.sleep(10)


def readings_loop():
    """Keep the read-only Reading Desk copy on Delta current (notes, texts, catalogue; no PDFs)."""
    dest, src = cfg().get("readings"), os.path.expanduser("~/Readings")
    if not dest or not os.path.isdir(src):
        return
    while True:
        if core.master_ok(cfg()["ssh_host"]):
            r = subprocess.run(["rsync", "-a", "--delete", "--exclude", "*.pdf", "--exclude", ".git", "--exclude", "node_modules",
                                src + "/", f"{cfg()['ssh_host']}:{dest}/"], capture_output=True, text=True, timeout=1800)
            if r.returncode == 0:
                rssh(f"chmod -R go-rwx {shlex.quote(dest)}", timeout=120)
                STATE["rd_sync"] = time.strftime("%Y-%m-%d %H:%M")
            else:
                log("readings sync:", r.stderr.strip()[:300])
        time.sleep(3600)


def down_cleanup():
    if STATE["node"] and STATE["tunnel"]:
        subprocess.run(["ssh", "-O", "cancel", "-L", f"127.0.0.1:{TPORT}:{STATE['node']}:8770", cfg()["ssh_host"]], capture_output=True, timeout=20)
    try:
        os.remove(PIDF)
    except OSError:
        pass


def run():
    """The background part (started by `up`)."""
    import signal
    open(PIDF, "w").write(f"{os.getpid()}\n")
    signal.signal(signal.SIGTERM, lambda *a: (down_cleanup(), os._exit(0)))
    STATE["since"] = time.strftime("%Y-%m-%d %H:%M")
    node, job, tok = read_server()
    STATE.update(token=tok, job=job)
    set_tunnel(node)
    for f in (tunnel_loop, bridge_loop, readings_loop):
        threading.Thread(target=f, daemon=True).start()
    subprocess.Popen(["caffeinate", "-i", "-w", str(os.getpid())])  # the Mac stays awake for the Babel bridge
    ThreadingHTTPServer(("127.0.0.1", PORT), P).serve_forever()


# ---------------------------------------------------------------- commands

def up(quiet=False):
    r = cfg()
    if daemon_pid():
        print("Already connected:", status_line())
    else:
        h = r["ssh_host"]
        if not core.master_ok(h):
            print(f"Logging in to {h} (a Terminal window opens; answer the prompts there)…")
            cid = host_cid(h)
            core.open_login(cid) if cid else subprocess.run(["ssh", "-fN", h])
            for _ in range(150):
                if core.master_ok(h):
                    break
                time.sleep(2)
            else:
                sys.exit(f"no connection to {h}")
        node, job, _ = read_server()
        if port_open(PORT):  # the Mac server: stop it (only one server may run the agents)
            subprocess.run(["/bin/zsh", os.path.join(APP, "desk.sh"), "stop"], capture_output=True)
            for _ in range(20):
                if not port_open(PORT):
                    break
                time.sleep(0.25)
        lf = open(LOG, "a")
        subprocess.Popen([sys.executable, os.path.abspath(__file__), "run"], cwd=APP, stdout=lf, stderr=lf,
                         stdin=subprocess.DEVNULL, start_new_session=True)
        for _ in range(40):
            if port_open(PORT):
                break
            time.sleep(0.25)
        print(f"Connected to the Research Desk on {node} (job {job}): http://localhost:{PORT}")
    if not quiet:
        subprocess.run(["open", f"http://localhost:{PORT}"])


def status_line():
    pid = daemon_pid()
    if not pid:
        return "not connected"
    try:
        s = json.loads(__import__("urllib.request").request.urlopen(f"http://127.0.0.1:{PORT}/api/remote_mac", timeout=5).read())
        return f"node {s['node']} (job {s['job']}), tunnel {'up' if s['tunnel'] else 'DOWN'}, since {s['since']}"
    except Exception as e:
        return f"running (pid {pid}) but not answering: {e}"


def down():
    pid = daemon_pid()
    if not pid:
        print("Not connected.")
        return
    os.kill(pid, 15)  # it cancels its tunnel and removes its pid file
    print("Disconnected. The server on Delta keeps running; `./desk.sh` reconnects.")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    if cmd == "up":
        up(quiet="quiet" in sys.argv[2:])
    elif cmd == "down":
        down()
    elif cmd == "run":
        run()
    else:
        print(status_line())
