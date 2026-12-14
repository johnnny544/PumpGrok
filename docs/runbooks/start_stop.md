# Start and stop runbook

Starting and stopping the desk under compose. The one-shot replay cycle is the health proof after every start.

## Quick start

```bash
docker compose up --build pumpgrok
docker compose ps
docker compose logs pumpgrok
docker compose run --rm pumpgrok run --mode paper --once --replay tests/fixtures/replay/smoke
docker compose down
```

`up --build` starts the single `pumpgrok` service. `ps` and `logs` confirm it is up and serving. The one-shot replay proves the running image still completes a cycle. `down` stops it.

## What start and stop do

- `up` builds the multi-stage image and starts one `pumpgrok` service with `PUMPGROK_PROFILE=paper`, the loopback health port, and `./var` bound to `/app/var`.
- The service keeps no restart policy for one-shot runs; a long-running serve form uses `unless-stopped`.
- `down` stops the container. Ledger and logs persist in the host `./var/` bind mount.

## Rules that apply to start and stop

- The container runs as the non-root `pumpgrok` user, while a host bind mount is owned by the host user. On Linux hosts, make the host `./var/` directory writable by the container user before the first `up`; do not paper over this with a compose user mapping, which changes the security posture.
- Keep the image build hermetic: the build copies `.python-version`, `pyproject.toml`, `uv.lock`, and `src/` only. Runtime secrets arrive via `.env`, never via build args.
- After every start or rebuild, run the one-shot replay cycle and `pumpgrok doctor` before calling the desk healthy.
- Probe health with `pumpgrok doctor` and the `/healthz` endpoint. Never probe endpoints with ad-hoc network tools.

## Continuous paper on live data

This is the unattended paper desk. It reads live pump.fun frames, scores them with the rule-based momentum strategy (no LLM key), and appends `source=paper` rows to `var/live-serve/ledger.sqlite`. That file is the book `live.min_paper_days` measures. Replay rows under `var/replay/` do not count. Buys are placed only when `pumpgrok state autonomy` is `autonomous-paper`. Any other level observes and journals refusals.

The RPC URL comes from `PUMPGROK_RPC__ENDPOINTS` (a keyless `https` URL). A paid provider key, when you have one, is `PUMPGROK_RPC__API_KEY` and is sent only as an `x-api-key` header.

Start it from the repo root after the seat tool grants in `docs/runbooks/setup.md`. Set `PUMPGROK_RPC__ENDPOINTS` to a keyless https URL and `PUMPGROK_HEALTH__PORT` to `8080` in the environment before the process starts (a paid key, if you have one, is `PUMPGROK_RPC__API_KEY`). Create the `var/` directory if it is missing, then:

```bash
pumpgrok state autonomy autonomous-paper --by human:operator --seat desk
pumpgrok run --mode paper
```

Run the second command in the background and keep its process id. One way is `nohup`, with stdout and stderr appended to `var/live-serve.out`. `--once` without `--replay` pumps one short live window and exits. That is a smoke check, not the 14-day run. `--serve` without `--replay` is the same long-running desk as `pumpgrok run --mode paper`.

What it writes:

- `var/live-serve/ledger.sqlite` -- paper ledger (`source=paper`), including fills, refusals, and the restart-recovery note.
- `var/live-serve/health.json` -- same body as `/healthz`. `ledger_source` is `paper`. A stale feed sets the desk seat `stale` and raises `data_age_s`.
- `var/live-serve/live-ticks/` -- recorded curve frames for that process.
- `http://127.0.0.1:8080/healthz` and `/metrics` when `PUMPGROK_HEALTH__PORT` is set. Port 0 writes the file only.

A dropped websocket reconnects with backoff (1s, then 2s, 4s, up to 16s) and does not exit the process. After 120s with no frame following a live frame, the desk journals `DataStale`, refuses new buys, and keeps the exit rules running. The next good frame clears that hold.

Stop it by sending SIGTERM to the process (the same signal `kill -TERM` sends). SIGTERM closes the ledger and rewrites `health.json` with `status` `stopped`. The kill switch does the same stop:

```bash
pumpgrok killswitch set --reason "pause the continuous paper run"
```

That writes `var/desk/KILLSWITCH`. The running process journals the stop and exits. It does not place new buys while the file is present. Clear it only after you mean to trade again (`pumpgrok killswitch clear --by human:operator --reason "..."`), then start the process again. A restart reads the serve ledger, journals `restart recovery:` with the open mints, and will not open a second buy on a mint that is already open.

`run --mode live` is still refused (exit 3). This command never signs and never sends.

## References

- Container build: `Dockerfile`
- Service definition: `docker-compose.yml`
- Subsystem health: `pumpgrok doctor`
- Engine proof cycle: `docs/runbooks/engine.md`
