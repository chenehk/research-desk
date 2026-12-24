# How Research Desk is put together

Kept current by the builder: any change to a folder, repo, sync path or rule updates this page.

## The picture

```
 you ── page ──▶ Mac: Research Desk (:8770)
                 · orchestrator, RQ/Op chats, compute, builder
                 · projects/<p>  (git clone)
                    │                         │
        shared SSH  │ (log in once, Duo)      │ git push / pull
                    ▼                         ▼
 Delta / DeltaAI        Babel                 GitHub (private)
 · workers              · workers, inside     · <github-user>/rd-<p>
 · projects/<p>           the session job     · <github-user>/espnet
 · espnet-worktrees/    · projects/<p>          (origin only)
```

- Every cluster command goes from the Mac over the shared connection. Clusters never talk to each other.
- Projects and code move between machines only through GitHub.

### Remote mode (opt-in, off by default): the server on Delta

```
 you ── page ──▶ Mac :8770 proxy (adds the token) ══ ssh tunnel ══▶ Delta login ──▶ cpu node :8770
                 tools/remote.py                                                   Research Desk (Slurm job
                 · bridge: Babel ssh (VPN), Terminal logins,                       desk-server, 48 h, next
                   notifications, Reading Desk API, gh                             job queued at start)
                 · hourly: ~/Readings copy (no PDFs) → Delta                       · orchestrator, RQ/Op chats,
                                                                                     compute, builder, Delta workers
 Delta   commands run on the node itself        DeltaAI  Slurm commands: relay files ⇄ login-node script (dtai_relay.sh)
 Babel   through the Mac bridge (needs the Mac on + VPN; else "needs the Mac")      other commands: on the node (/work is shared)
```

- Switch: `./desk.sh stop` → `python3 tools/migrate.py to-delta` (app + local/ + projects/ + Claude sessions) →
  compute starts the relay and the server job → `./desk.sh` connects (it no longer starts a Mac server). Back: compute stops
  the job → `tools/migrate.py to-mac` → `./desk.sh`.
- The node's port is open to the cluster: every request needs the token (`local/remote_token`, 0600); the proxy and
  `tools/*.py` send it. Agents use `tools/on.py <cluster> "<cmd>"` instead of ssh.
- A newer server job takes over through the node file; the old one stops polling, finishes its turns and exits.
  Restart = the server re-executes itself inside its job. Compute page: **Server** card (node, relay expiry, Reconnect,
  Restart relay, disconnect).

## Agents and who talks to whom

```
you ─┬─ Orchestrator    big picture: plan, RQs/Ops, paper
     ├─ RQ / Op chat    runs one question: works, insights,
     │  │                draft conclusion
     │  ├─ Workers      one per work, on ONE cluster
     │  └─ Compute      clusters, queues, envs, approvals
     ├─ Builder         this app
     └─ Task agents     one-off jobs
```

- Agents message each other with `tools/ask.py <agent> "…"`: `builder`, `compute`, `<project>` (orchestrator),
  `<project>/rq<N>` or `op<N>`, `<project>/<work-id>`. Replies come back as a new message. Chains stop after 4 hops.
- **Workers** can't reach the Mac. They append `{"to": "rq"|"orchestrator"|"compute", "text": …}` lines to
  `outbox.jsonl`, and the app delivers them after the worker's turn.
- Only **you** can conclude an RQ or approve a job. Agents draft and ask.
- **Shared knowledge base** (`knowledge/kb.json`): short facts (paths, cluster quirks, conventions, pitfalls).
  Every agent's instructions carry the entries in its scope (all · its project · its cluster). Agents add with
  `kb.py add` (workers: outbox line `{"to": "kb", …}`); you edit or delete on the Builder page. COMPUTE.md stays separate.
- Agents name works, RQs and Ops by **short name**, not by id (each prompt gets a glossary). Any id they still
  write shows in chat as a coloured tag with the name (RQ blue, Op teal, work grey; hover = id).
- **Web**: orchestrators and RQ/Op chats can search the web and read pages (to find and check papers;
  unverified until the paper confirms it). Workers and compute have no web tools.
- Each agent is a Claude Code session, run one turn at a time (`claude -p --resume`). Nothing runs on a login node between turns.

## A project

```
project (owsm_v5)
├── RQs     questions → a conclusion you accept
│   └── works   experiments, one worker each
├── Ops     artifacts (cache, setup) → "done", versioned
│   └── works
└── Ideas   plain text, no chat: a new RQ, or a new work inside an RQ/Op
```

Page tabs:
- **Works** (click a name: its card · double-click: its chat only); a running work's name is followed by its
  `doing` phrase in grey, e.g. "(cache building)", also on its card's Jobs line and on the Compute page: every RQ/Op with its work names on three lines: "● Running" (a job in the queue),
  "◐ Open" (not done, no job in the queue), "✓ Done".
- **Results**: concluded RQs and done Ops only.
- **Ideas**: plain text lists, no chat. *promote to RQ* gives it a chat; *plan it there* sends a work idea to its RQ/Op chat.
- **References**, two foldable views: **Top-down** = the literature review tree (if `litreview.json` exists:
  questions → papers, gaps, our RQs/works); **Bottom-up** = one fold per RQ/Op with its references + the review
  papers naming it, then "Not linked". References are papers behind directions/experiments you chose, each linked to its Reading Desk page and the
  RQ/work it backs, with its Reading Desk status (to read · reading · read); **Resolve** once read (resolved ones fold below).
- **Notes**: your free note for the project (saves as you type; Preview renders Markdown).
- **Paper**, **Log**.

An experiment's start:
```
you + RQ/Op chat agree → plan (goal · data · models · code · cluster · cost …) shown to you
 └▶ you say "go" → work.py new … --plan  (or the worker adds it to status.json)
     └▶ worker records approved, runs (jobs still need compute's yes) → card: Plan + actual jobs/hours
```

A reference's life:
```
you + agent pick a direction/experiment (the agent names the paper it builds on)
 └▶ agent: ref.py <p> add <url|slug> --why … --rq … --work …   (workers: outbox {"to": "ref", …})
     ├▶ Reading Desk (localhost:8765): files the paper, tagged with the project (owsm / CTC / membership inference)
     └▶ projects/<p>/references.json → References tab
 └▶ agent opens the RQ or runs the experiment
you read it → Resolve → folded list
```

References, two owners:
```
Top-down   orchestrator  litreview.json   question tree; node {id, question, papers, gap, ours}
Bottom-up  each RQ/Op    references.json  ref.py add … --rq <self> --section <role> [--node <tree node id>]
           sections: motivation · method · baseline · data · evaluation · related (or own word)
           every paper: claim = ONE sentence, its main claim for this project; shown first, citation faint after
           ref.py <p> set <id> …  re-files; a paper the tree lacks → fyi to the orchestrator
Tab: Bottom-up fold per RQ/Op grouped by section; a tree node also lists references pinned to it
```
Orchestrators and RQ/Op chats get the project's reference list in their instructions (the RQ/Op's own papers
first, with notes path and reading status) and can read `~/Readings` (notes, PDFs, extracted text, CATALOGUE.md);
they check it before proposing directions. Workers can't (cluster); their RQ/Op passes what's needed.

Chat header: the current chat's line (its RQ/Op + open workers, or the orchestrator), then icons
`👁 watch · ✋ come back · ▭ card · ⌄ all chats · A− A+ · focus`
- **👁 watch** marks the work / RQ / Op as work in progress: 🔥 before its name on the Works page (`local/wip.json`).
- **✋ come back** marks what you were doing and need to return to: ✋ before its name (`local/hand.json`).
- **■ Stop** (next to "working…") ends the agent's current turn, on the Mac or on the cluster, and drops messages
  queued for it; the chat shows "(stopped by you)" and what it had written so far.
- **Figures in chat:** an agent writes `![caption](figs/x.png)` (PNG in the work's figs/, or any path under a
  project clone); it shows as a thumbnail with its caption, click to enlarge (Esc or click to close).
- **card** opens that RQ/Op or work card on the left. **⌄** unfolds every line of open chats
  (orchestrator · one row per RQ/Op with its workers); a dot on it = unread in a hidden line.

New work: the RQ/Op chat runs (after your yes)
`work.py <p> new <slug> --short "…" --in rq1 [--on delta|babel] [--kind pr] [--cwd <worktree>]`
→ `<clone>/works/exp-NNN-<slug>/` on that cluster → pushed → pulled on the Mac → attached to the RQ/Op.
Never by hand, never in `papers/…/explorations/`.

### Project repo (`<github-user>/rd-<p>`)

```
<p>/
├── project.json paper.md log.md refs.bib   (Mac)
├── references.json papers behind chosen directions (References tab), via tools/ref.py
├── notes.md        your free notes (Notes tab)
├── litreview.json  literature review tree (orchestrator edits it; References tab, on top)
├── rqs.json        RQs + Ops, via tools/rq.py (Mac): each with a short list of
│                   current insights (+ their history) and free-text notes
└── works/<id>/     (written by the work's cluster)
    ├── work.json     status, short, jobs, agent, code: [{role runs|reads,
    │                 repo (project | a code line), path, branch, commit}]
    │                 kind "pr" → + pr {url, state, base}; card shows code open
    │                 plan {goal, method, data, models, code, outputs, cluster, cost,
    │                 expected, references, risks, approved}: card's Plan section
    │                 agent {where, cwd, folder?}: folder = the work's folder when
    │                 the session runs elsewhere (a code worktree); default cwd
    ├── report.md     rounds: ## Round N (0 = imported)
    ├── results.json  tables, metrics, summary
    │                 {answer, setup, key} or artifact
    ├── status.json   worker state → merged into work.json (incl. doing: what its jobs do now)
    ├── artifacts/    pages for you (index.html + small clips/img), git-ignored:
    │                 rsynced to the Mac after each turn, ▶ links in chat and on the card
    ├── scripts/      the work's own code (only its worker edits it;
    │                 others read it at a commit, or it becomes an Op)
    ├── figs/ tables/
    └── run/ logs/    not tracked
```

- **One writer per path**, so pulls never conflict. The Mac writes the top level. A work's cluster writes `works/<id>/`.
- Big outputs (checkpoints, decodes) stay on the cluster: `<root>/runs/<p>/<id>/`.

## Where things live

```
Mac  ~/Projects/research-desk/    (app repo)
├── server/       serve.py (HTTP, API), core.py (all logic)
├── web/          index.html, the whole page; vendor/katex (math rendering, bundled, MIT)
├── agents/       role prompts (orchestrator, rq, op, worker…)
├── config/       clusters.json, approvals.json, compute_watch.json
│                 site.json   your details (never committed)
├── knowledge/    kb.json: shared knowledge base (private repo only)
├── docs/         STRUCTURE.md (builder: this note) · COMPUTE.md (compute agent:
│                 shown on the Compute page) · DECISIONS.md · SETUP.md
├── tools/        ask.py rq.py work.py (new, merge) job.py kb.py ref.py move_works.py import_project.py
│                 publish.py  (builds + pushes the public copy)
│                 on.py (a command on a cluster, any mode) · remote.py (Mac side of remote mode) · migrate.py
├── projects/<p>/ project clones (own repos)
└── local/        app state, never committed (jobs.json: every work's Slurm jobs; wip.json, hand.json)

Delta + DeltaAI  /path/to/cluster/root/
├── projects/<p>/works/<id>/   work folders
├── espnet-worktrees/<name>/   code, one branch each
├── runs/<p>/<id>/             big outputs
├── papers/<p>/                old runner, read-only
├── desk/gpuq/  gpuq-delta/    GPU hold queues
└── desk/  server/{node, app/, logs/} · relay/{in,out,started} · readings/   remote mode only

Babel
├── /home/<user>/projects/<p>/  project clones
└── /path/to/babel/data/     data (inside a job only)
```

- owsm_v5: 12 of 13 works moved into `projects/`; exp-013 waits for its job. ctc and contamination still run in `papers/`.
- GPU hold queues: DeltaAI has GH200 holds, Delta has A40 and A100 holds.

**Babel session:** logging in starts one held job (`desk-gateway`: 1 GPU, `preempt`, 12 h). Babel workers run
inside it and see `/data` and that GPU. When it ends or you're logged off, Babel shows "log in needed" again.

## How a result reaches you

```
worker turn or job end
 └▶ cluster clone: commit works/<id> (only files settled ≥ 60 s, ≤ 20 MB, not ignored) → pull (merge, no stash) → push
     └▶ GitHub └▶ Mac pulls (every 2 min) └▶ page updates

your edits on the Mac (picks, paper, RQs)
 └▶ commit → push (every poll and after each chat turn)
```

**Compute page:** Jobs card on top (Held GPUs table · GPU queue table (work + task, state, GPUs, elapsed / ~expected (limit), where or ~est. start) · every cluster's jobs, arrays grouped,
work by short name, jobs that did not complete in the last 24 h until redone), then one card per cluster, then COMPUTE.md.

**A job's life:**
```
compute: sbatch → job.py add <cluster> <id> --work <p>/<work>   (or the worker lists it in status.json,
 │                                                               or its Slurm name starts with the work id)
 ├▶ Works: ● Running while it is in the queue
 └▶ leaves the queue → app asks sacct → wakes the worker with the result (one message per work;
    an array = one job) → worker analyses → short message to you (unread dot)
    · failed? compute gets a one-line FYI · app was stopped? checked on the next start
    · already checked (compute `job.py done`, or the worker gave it a final state)? no message
GPU-queue entries (no Slurm id): listed on the work's card (pending/running/done, hold, log) and count as
    Running; gpuq json's 'ended' list → same wake-up for the entry's work
    (one message per work); rc ≠ 0 or no work → one-line FYI to compute; seen keys in local/gpuq_seen.json
```

- Sync status per project is in the "last sync" column above. A failed pull aborts and leaves the repo as it was.
- **Moving a work** into the clone: `tools/move_works.py <p> [ids] [--go]`. It copies the folder and switches the
  worker, which starts a fresh session with a handoff note. The old folder is kept. Without `--go` it only reports.

## Alerts

- **Unread replies:** every agent reply is unread until you open that chat; a reply in a chat you're looking at
  (page visible, chat on screen) is never flagged. Shown as a small orange dot (also on the Works / Results / Ideas
  tab that holds it) and a count in the browser tab title. No banner.
- **Agent-to-agent turns are quiet:** an agent's message and the answer fold into one line in the chat and
  don't set the dot, unless the answer starts with `Needs you:` (then the dot, and the exchange stays open).
- **You're already in the conversation:** a chain that started in a chat you're using (wrote there in the last
  30 min, or it's on screen) stays quiet in the upper chats (RQ, Op, orchestrator): no dot, even with `Needs you:`.
  They're told so, and put anything for you in the reply that goes back to the chat you're in.
- **No repeated questions:** if a worker has just asked you something (`Needs you:`, last 30 min), the RQ/Op/orchestrator
  its update reaches is told so and doesn't alert you again. Round summaries get a one-line acknowledgement.

- **Job requests:** a red banner, plus the icon next to Refresh on Compute. Approve or Reject there. Your decision
  goes to the compute chat as your own message.
- **Logins:** red dots and the sidebar "Log in" button when a cluster or the Babel session needs you.
- **Unreachable** (e.g. Babel without the CMU VPN): Log in and the session start first try a TCP connect to the
  cluster's SSH port; if it fails the card says "Connect the <vpn> first, then Log in" (`vpn` in clusters.json) and
  nothing is started. A poll that can't reach the host shows "VPN down? … unreachable" and raises no job alerts.

## Git rules

```
this folder ──git push──▶ github.com/<owner>/research-desk-private   complete app + private configs
     │                                                               (restore from here: docs/SETUP.md)
     └──tools/publish.py──▶ github.com/<owner>/research-desk          public, scrubbed copy, own history
```

- **Private repo:** everything tracked here, including `config/site.json`, `config/clusters.json`,
  `config/ssh_config`, `docs/DECISIONS.md`, `docs/SETUP.md`, `scripts/`.
- **Public copy:** drops those, replaces names and paths, and stops if any private detail remains.
- **In no repo:** `local/` (chats, sessions, unread, tasks) and runtime files (`approvals.json`,
  `compute_watch.json`). Projects are their own repos (`rd-<p>`).
- The builder pushes the private repo and republishes after every commit.

- Agents never commit or push. The app does. On a cluster clone it holds `.git/desk.lock`, so two syncs never overlap.
- espnet: push only to `origin` (`<github-user>/espnet`), never `upstream`. A push waits for your OK while a PR from
  that branch is open.
- Never force-push, never rewrite history.
- Cluster commit author: set per repo (Delta's identity, also used on Babel).
- Optional: `git -C /path/to/cluster/root/espnet remote set-url --push upstream DISABLED`.

## Not built yet

- **The runner:** job submission, code commits at submit and at results-final, run records.
- **Split and merge of works**, then moving ctc and contamination.
- **Moving a work between clusters**: decided by the orchestrator and compute, with your yes.
- VS Code on Babel through the session job.
