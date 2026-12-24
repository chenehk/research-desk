#!/usr/bin/env python3
"""Research Desk: local project manager for research across clusters.

    python3 server/serve.py          (DESK_PORT, default 8770; binds 127.0.0.1)
    DESK_REMOTE=1 python3 server/serve.py --host 0.0.0.0 --port 8770
                                     remote mode, in a Slurm job: every request needs X-Desk-Token (local/remote_token)

Serves web/index.html and a small JSON API. A background thread polls the clusters over the
shared SSH connections and wakes a work's agent when one of its Slurm jobs ends.
"""
import json, mimetypes, os, sys, threading
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs, unquote

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import core  # noqa: E402

for _t, _e in (("audio/ogg", ".opus"), ("audio/ogg", ".ogg"), ("audio/flac", ".flac"), ("audio/mpeg", ".mp3"),
               ("audio/wav", ".wav"), ("audio/mp4", ".m4a"), ("video/mp4", ".mp4"), ("image/webp", ".webp"),
               ("font/woff2", ".woff2"), ("text/css", ".css"), ("text/javascript", ".js")):
    mimetypes.add_type(_t, _e)

WEB = os.path.join(core.APP, "web")


class H(BaseHTTPRequestHandler):
    def log_message(self, fmt, *a):
        pass

    def send(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def send_file(self, full):
        """Serve a file, with byte ranges (audio/video players need them to play and seek)."""
        ctype = mimetypes.guess_type(full)[0] or "application/octet-stream"
        size = os.path.getsize(full)
        rng = self.headers.get("Range", "")
        m = __import__("re").match(r"bytes=(\d*)-(\d*)$", rng.strip())
        if not m or (not m.group(1) and not m.group(2)):
            data = open(full, "rb").read()
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)
            return
        if m.group(1):
            start, end = int(m.group(1)), int(m.group(2)) if m.group(2) else size - 1
        else:
            start, end = max(0, size - int(m.group(2))), size - 1
        end = min(end, size - 1)
        if start > end:
            self.send_response(416)
            self.send_header("Content-Range", f"bytes */{size}")
            self.end_headers()
            return
        with open(full, "rb") as f:
            f.seek(start)
            data = f.read(end - start + 1)
        self.send_response(206)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n) or b"{}")

    def authorized(self):
        """Remote mode: the port is open to the whole cluster network, so every request carries the token
        (the Mac's proxy adds it; agents and tools send $DESK_TOKEN)."""
        if not core.REMOTE:
            return True
        import hmac
        if hmac.compare_digest(self.headers.get("X-Desk-Token", ""), core.desk_token()):
            return True
        self.send(403, {"error": "token required"})
        return False

    def do_GET(self):
        if not self.authorized():
            return
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        p = u.path
        try:
            if p.startswith("/vendor/"):  # bundled page libraries (KaTeX)
                full = os.path.realpath(os.path.join(WEB, unquote(p[1:])))
                if not full.startswith(os.path.realpath(os.path.join(WEB, "vendor")) + os.sep) or not os.path.isfile(full):
                    return self.send(404, {"error": "not found"})
                return self.send_file(full)
            if p in ("/", "/index.html"):
                return self.send(200, open(os.path.join(WEB, "index.html"), "rb").read(), "text/html; charset=utf-8")
            if p == "/api/projects":
                return self.send(200, core.list_projects())
            if p == "/api/remote":
                return self.send(200, core.remote_status())
            if p == "/api/doc":
                return self.send(200, {"text": core.doc(q.get("name", ""))})
            if p == "/api/repos":
                return self.send(200, core.repo_status())
            if p == "/api/clusters":
                return self.send(200, {"state": core.rjson(core.CLUSTER_STATE, {}), "config": core.clusters_cfg(), "logins": core.LOGINS})
            if p.startswith("/api/project/"):
                parts = p.split("/")[3:]
                proj = parts[0]
                if len(parts) == 1:
                    return self.send(200, core.project_detail(proj))
                if parts[1] == "work":
                    return self.send(200, core.work_detail(proj, parts[2]))
                if parts[1] == "item":
                    return self.send(200, core.result_item(proj, q["work"], q["key"]))
            if p == "/api/diff":
                return self.send(200, core.git_show(q["project"], q["work"], q.get("commit"), q.get("path"),
                                                    q.get("worktree") == "1", int(q.get("idx") or 0)))
            if p == "/api/chat":
                return self.send(200, core.chat_state(q["key"]))
            if p == "/api/tasks":
                return self.send(200, core.list_tasks())
            if p == "/api/jobs_view":
                return self.send(200, core.jobs_view())
            if p == "/api/jobs":
                return self.send(200, core.jobs_load())
            if p == "/api/approvals":
                return self.send(200, core.approvals())
            if p == "/api/note":
                return self.send(200, core.note_get(q["project"]))
            if p == "/api/refs":
                return self.send(200, {"refs": core.refs_view(q["project"]), "tag": core.reading_tag(q["project"])})
            if p == "/api/kb":
                return self.send(200, core.kb_load())
            if p == "/api/wip":
                return self.send(200, core.wip(q.get("kind", "wip")))
            if p == "/api/unread":
                return self.send(200, core.unread())
            if p == "/api/events":
                lines = open(core.EVENTS).read().splitlines()[-50:] if os.path.exists(core.EVENTS) else []
                return self.send(200, [json.loads(l) for l in lines])
            if p.startswith("/files/"):
                rel = unquote(p[len("/files/"):])
                full = os.path.realpath(os.path.join(core.PROJECTS, rel))
                if not full.startswith(os.path.realpath(core.PROJECTS) + os.sep) or not os.path.isfile(full):
                    return self.send(404, {"error": "not found"})
                return self.send_file(full)
            return self.send(404, {"error": "not found"})
        except Exception as e:
            return self.send(500, {"error": str(e)})

    def do_POST(self):
        if not self.authorized():
            return
        p = urlparse(self.path).path
        try:
            b = self.body()
            if p == "/api/bridge/take":
                return self.send(200, core.bridge_take(b.get("status"), min(int(b.get("wait", 25)), 50)))
            if p == "/api/bridge/post":
                return self.send(200, core.bridge_post(b["id"], b.get("lines"), b.get("rc"), b.get("out", ""), b.get("err", "")))
            if p == "/api/on":
                cc = core.clusters_cfg()
                c = cc.get(b["cluster"]) or next((v for v in cc.values() if v.get("host") == b["cluster"]), {})
                if not c.get("host") or c.get("disabled"):
                    return self.send(200, {"error": f"no enabled cluster {b['cluster']}"})
                rc, out, err = core.ssh(c["host"], b["cmd"], timeout=min(int(b.get("timeout", 60)), 600))
                return self.send(200, {"rc": rc, "out": out, "err": err})
            if p == "/api/chat":
                return self.send(200, core.agent_send(b["key"], b["text"], b.get("attachments")))
            if p == "/api/results":
                core.save_results(b["project"], b["picks"])
                return self.send(200, {"ok": True})
            if p == "/api/login":
                return self.send(200, core.open_login(b["cluster"]))
            if p == "/api/terminal":
                return self.send(200, core.open_terminal(b["cluster"]))
            if p == "/api/logout":
                return self.send(200, core.close_login(b["cluster"]))
            if p == "/api/agent_msg":
                return self.send(200, core.agent_message(b["from"], b["to"], b["text"], b.get("depth", 0), bool(b.get("fyi"))))
            if p == "/api/project/new":
                return self.send(200, core.create_project(b["name"], b.get("title", ""), b.get("sections") or []))
            if p == "/api/task/new":
                return self.send(200, core.create_task(b.get("title", ""), b.get("where", "local"), b.get("cwd", "")))
            if p == "/api/task/update":
                return self.send(200, core.update_task(b["id"], title=b.get("title"), notes=b.get("notes"), status=b.get("status")))
            if p == "/api/rq":
                b = dict(b)
                b.pop("by_user", None); by_user = not b.pop("from_agent", False)
                return self.send(200, core.rq_update(b.pop("project"), b.pop("op"), b.pop("id", None), by_user=by_user, **b))
            if p == "/api/approval":
                return self.send(200, core.decide_approval(b["id"], b["decision"], b.get("reason", "")))
            if p == "/api/viewing":
                return self.send(200, core.viewing(b.get("keys")))
            if p == "/api/project_order":
                return self.send(200, core.set_project_order(b.get("names") or []))
            if p == "/api/work_new":
                return self.send(200, core.new_work(b["project"], b["slug"], b["short"], b.get("title", ""), b.get("question", ""),
                                                    b.get("rq"), b.get("where", "delta"), b.get("cwd"), b.get("kind"), b.get("plan")))
            if p == "/api/job":
                if b.get("op") == "done":
                    return self.send(200, core.job_done(b["cluster"], b["id"], b.get("by", "")))
                return self.send(200, core.job_add(b["cluster"], b["id"], b["work"], b.get("name", ""), b.get("report", ""), b.get("by", "")))
            if p == "/api/note":
                return self.send(200, core.note_set(b["project"], b.get("text", "")))
            if p == "/api/ref":
                op, pr = b.get("op", "add"), b["project"]
                if op == "add":
                    return self.send(200, core.ref_add(pr, b.get("src", ""), b.get("why", ""), b.get("rq"), b.get("work"), b.get("from", ""),
                                                       b.get("section"), b.get("node"), b.get("claim")))
                if op == "set":
                    return self.send(200, core.ref_set(pr, b["id"], **{k: b.get(k) for k in ("rq", "work", "section", "node", "why", "claim")}))
                if op == "resolve":
                    return self.send(200, core.ref_resolve(pr, b["id"], b.get("on", True)))
                if op == "delete":
                    return self.send(200, core.ref_delete(pr, b["id"]))
                return self.send(400, {"error": "op is add, set, resolve or delete"})
            if p == "/api/kb":
                op = b.get("op", "add")
                if op == "add":
                    return self.send(200, core.kb_add(b.get("topic", ""), b.get("text", ""), b.get("scope", "all"), b.get("from", "")))
                if op == "update":
                    return self.send(200, core.kb_update(b["id"], b.get("text"), b.get("topic"), b.get("scope"), b.get("from", "")))
                if op == "delete":
                    return self.send(200, core.kb_delete(b["id"]))
                return self.send(400, {"error": "op is add, update or delete"})
            if p == "/api/stop":
                return self.send(200, core.stop_turn(b["key"]))
            if p == "/api/wip":
                return self.send(200, core.set_wip(b["key"], bool(b.get("on")), b.get("kind", "wip")))
            if p == "/api/work_merge":
                return self.send(200, core.merge_work(b["project"], b["from"], b["into"], bool(b.get("dry"))))
            if p == "/api/restart":
                return self.send(200, core.request_restart())
            if p == "/api/poll":
                return self.send(200, core.poll_all())
            return self.send(404, {"error": "not found"})
        except Exception as e:
            return self.send(500, {"error": str(e)})


def main():
    import argparse, time
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=int(os.environ.get("DESK_PORT", "8770")))
    a = ap.parse_args()
    if a.host not in ("127.0.0.1", "localhost") and not core.REMOTE:
        sys.exit("binding beyond localhost needs remote mode (DESK_REMOTE=1), which requires the token")
    os.environ["DESK_PORT"] = str(a.port)
    for i in range(120):  # remote mode: a previous server on this node may still be finishing its turns
        try:
            srv = ThreadingHTTPServer((a.host, a.port), H)
            break
        except OSError as e:
            if not core.REMOTE or i == 119:
                raise
            print(f"port {a.port} busy ({e}); retrying in 15 s", flush=True)
            time.sleep(15)
    threading.Thread(target=core.poller, daemon=True).start()
    threading.Thread(target=core.send_after_restart, daemon=True).start()
    if core.REMOTE:
        threading.Thread(target=core.remote_watch, daemon=True).start()
    print(f"Research Desk on http://{a.host}:{a.port}" + (" (remote mode)" if core.REMOTE else ""), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
