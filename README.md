# Research Desk

A local project manager for research that runs on several Slurm clusters: one page, a small Python server (standard library only) and Claude Code agents (orchestrator, RQ chats, workers on the clusters, compute, builder).

Copy `config/site.example.json` to `config/site.json` and `config/clusters.example.json` to `config/clusters.json`, fill in your details, then `./desk.sh start`. How it fits together: [`docs/STRUCTURE.md`](docs/STRUCTURE.md).

---

# Research Desk

Local project manager for research that runs on several Slurm clusters. Python standard library
only (no installs); one HTML page.

| Path | What |
|---|---|
| `desk.sh` | start/stop/status, `lid on/off` (keep running with the lid closed) |
| `server/serve.py` | HTTP server + JSON API on 127.0.0.1:8770 |
| `server/core.py` | projects on disk, SSH + cluster polling, job tracking, agents, git diffs |
| `web/index.html` | the whole UI (vanilla JS) |
| `agents/*.md` | role prompts: orchestrator, worker, compute, builder |
| `config/clusters.json` | clusters: hosts, roots, accounts, partitions, limits, envs |
| `projects/<p>/` | one project each (its own git repo): project.json, claims.json, results.json (picks), paper.md, log.md, refs.bib, works/<id>/{work.json, report.md, results.json, figs/, scripts/} |
| `tools/import_project.py` | import an old Quarto paper-runner project from a cluster, read-only |
| `local/` | app state, git-ignored: chats, sessions, cache, events, settings.json |

Agents are Claude Code sessions run one turn at a time (`claude -p --resume`): orchestrator, compute
and builder locally; each worker where its work folder is (`work.json` → `agent.where`/`cwd`),
started over the shared SSH connection. Nothing long-lived runs on a cluster.

Remote mode (opt-in): the server runs in a Delta Slurm job (`DESK_REMOTE=1`); the Mac connects with `./desk.sh`
(`tools/remote.py`: tunnel, token proxy, Babel bridge); `tools/migrate.py` moves state both ways. See STRUCTURE.md.

Cluster cards: Log in (Terminal.app runs `ssh -fN`, user answers Duo), Terminal and VS Code
(`vscode://vscode-remote/ssh-remote+<host><path>`) over the shared connection. Work cards link
their code repo and folder in VS Code. Babel VS Code waits for the gateway job.

Cluster rules: Delta/DeltaAI login nodes kill >30 min CPU or >7 days. Babel login node: light
commands only; /data only inside a job. PSC is under maintenance.

Repos, folders, sync and the git rules: `docs/STRUCTURE.md` (shown on the Builder page; keep it current).
Pages: one per project, plus Compute (cluster panels + compute agent) and Builder (structure + builder agent).

Not built yet: job submission with automatic commits (runner), the new folder
layout on the clusters, GitHub hub sync, Babel gateway job.
