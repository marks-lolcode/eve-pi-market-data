# Handoff — market-orders workflow resilience (2026-12-25)

## What changed
- `build_repro_candidates.py` v1.1: `fetch_json` retries 5xx, 429, OSError/timeouts, truncated
  bodies and bad JSON (5 attempts, 5/10/20/40 s backoff). 60 s per request, 150 s total per call
  (3 calls in sequence stay inside the 10 min job cap). Other 4xx fail immediately.
- `market-orders.yml`: job `timeout-minutes` 20 -> 10; "Append PI orders to archive branch" step
  capped at `timeout-minutes: 4`.

## Why (non-obvious)
- 2026-12-25 16:25 run failed: `raw.githubusercontent.com` returned `503 Backend.max_conn reached`
  for `typeMaterials.json`. One request, no retry, so the whole sweep died.
- Same-day re-run took 7m33s: `git fetch origin pi-orders-archive` stalled 7 min with no output
  (16:48:10 -> 16:55:13); the push then took 2 s. GitHub-side slowness, not our retry loop.
- A step timeout deliberately turns the run red (loud, emails the recipients). The `data` branch
  is published BEFORE the archive step, so a timeout there loses no snapshot, only that hour's
  archive file.

## Limits
- Repo is public: Actions minutes are free and unmetered. If it ever goes private, Free plan is
  2,000 min/month; hourly job ~1 min is ~730/month.
- Both workflows share the `market-data-publish` concurrency group (`cancel-in-progress: false`),
  so a stalled run delays the next one.

## NOT verified
- Retry path against a real 503: the live run (51816958236, green) took the no-failure path.
  Retry, give-up, 404 and truncated-body behaviour were checked only against a mocked
  `urlopen` with `sleep` patched out, so the 150 s deadline cut-off was not exercised.
- The 4-minute archive step cap and 10-minute job cap have not been triggered or run live.
- GitHub disables scheduled workflows after 60 days with no repo activity. Unchecked whether
  `data` / `pi-orders-archive` pushes count as activity; no keepalive step exists.
- A manual dispatch from the fix branch published to `data` and `pi-orders-archive` once
  (same output as a master run).
