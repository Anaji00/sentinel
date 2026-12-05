# Software engineering next steps, 4 Dec 2026 (UTC)

Research only. Nothing was edited, deployed, restarted or committed apart from this file. Measurements taken about 03:00-03:45 UTC on 4 Dec.

## 1. Make CI run at all (do first)

GitHub shows no successful run (checked up to the latest 100), including the last 20 of each workflow (`CI`, `verify`) back to 11 Sep. Latest run (2 Dec 04:27 UTC, commit "3.0.1"):

| Job | Where it stops | Cause |
|---|---|---|
| `CI` lint-and-test, `verify` backend | Set up Python | `cache: pip` finds no `requirements.txt` or `pyproject.toml`. Lint, model check, shellcheck and pytest never run. |
| Frontend | `npm ci` | ERESOLVE: `react-simple-maps@3` against React 19. The Dockerfile uses `--legacy-peer-deps`; the workflow does not. Typecheck, tests and build never run. |
| Compose validity | `docker compose config` | Reproduced locally from `.env.example`: `METRICS_TOKEN` is required, and the placeholder `sed` fills only PASSWORD, SECRET and KEY names. |
| Security (advisory) | pip-audit, bandit | 19 known vulnerabilities in 6 packages; bandit reports SQL-string warnings and one SHA1 use. Not triaged. |

Fix: `cache-dependency-path: requirements-*.txt` (or drop the cache), `npm ci --legacy-peer-deps`, add TOKEN to the placeholder pattern. Effort: about an hour, plus an unknown amount once the suite first runs on Linux with no `.env`. Risk: low (no runtime code). Verifying needs a push.

## 2. A deploy gate that cannot be piped away

`scripts/redeploy.sh` guards the trading window and saves logs, but runs no test. There is no git hook. A deploy ran past a failing guard test because pytest was piped through `tail`. 14 stale pytest processes were reported; I found none now and did not establish why they hung.

Fix: `scripts/gate.sh` with `set -euo pipefail` that runs ruff F,E9 on changed files and pytest with an overall time limit that kills the process tree, then writes a stamp holding a hash of `services/` and `shared/`. `redeploy.sh` refuses when the stamp does not match, unless `FORCE=1`. No new package. Effort: half a day. Risk: low to medium; a slow or flaky suite blocks an urgent fix, and other sessions editing the shared folder invalidate the stamp.

## 3. Correlation engine: memory and an unexplained restart

- `memory.peak` 3.31 GiB of the 3.5 GiB limit (95%) in the 6.5 hours since its restart; 3.04 GiB at 03:40.
- Docker restarted it at 21:05:33 UTC on 3 Dec (RestartCount 1). The last log line before is 21:04:48; there is no shutdown message or traceback. Cause not established: the cgroup counters start again at zero and `docker events` returned nothing.
- Limits across 32 running containers add to 40.8 GiB; the Docker VM has 25.4 GiB. TimescaleDB was at 78% of its limit, correlation 69% at an earlier reading.

Fix: first record why a container last exited (a small host watcher on `docker events` die/oom, appended to a file and shown in platform health). Then find what grows in correlation (sizes of its in-process caches and windows, logged hourly) before another limit change. Effort: 1 day. Risk: low if it only counts; `tracemalloc` on this process would add memory, so avoid it live.

## 4. Commit, decide what is public, and copy backups off the laptop

- 79 changed or untracked paths on top of `0aef3d7`; containers run from this working folder, so the running system has no commit that describes it.
- The GitHub repository is **public**. 122 files under `reports/` are tracked, including data dumps (graph and regrade backups). 12 reports are untracked, among them the IMF permission email draft. No `.env` file and no personal e-mail address was found in tracked files; I did not run a full secret scan.
- Daily backup works (newest 3 Dec 13:00 UTC, 4.1 GB, 5 kept; restore tests recorded as passed on 29 Nov), but `backups/` (20 GB) sits on the same disk as the data.

Fix: owner decides public or private and which reports belong in git; commit in pieces after the alternative-data deploy settles; copy the newest snapshot to another drive. Effort: 1-2 hours. Risk: making the repository private limits free CI minutes; history keeps what was already pushed.

## 5. Structure: shrink the files that every change touches

Largest: `correlation/main.py` 3,809 lines, `collector-tradfi/main.py` 3,581, `migrate.py` 3,447, `enrichers/tradfi.py` 3,006, `agents/base.py` 2,976. 358 of 672 test files call `read_text(...)`, many to assert on source text, so moving code breaks tests that check wording rather than behaviour.

Fix: no rewrite. Start with correlation (it also has the memory problem): when a rule path changes, move its pure logic to `shared/utils/` and replace that path's source-text assertions with behaviour tests, keeping each incident's guard. Effort: ongoing, 1-2 days per extraction. Risk: medium; do it only after items 1 and 2.

## Smaller

Docker holds 26 GB of reclaimable images and 20 GB of build cache, and 25 exited containers (host has 90 GB free). Clearing is the owner's call.

## Not checked

The full test suite was not run. No frontend review. The security findings were not read one by one.
