# Verification

## Offline suite

Run `npm test` from the checkout. It invokes `node --test` with no install step.
The GitHub Actions workflow runs only this suite.

Local results on 2026-12-18 were identical across the CI matrix.

| Node.js | Passed | Failed | Skipped |
| --- | ---: | ---: | ---: |
| 18.20.8 | 18 | 0 | 0 |
| 20.19.5 | 18 | 0 | 0 |
| 22.22.1 | 18 | 0 | 0 |
| 24.11.1 | 18 | 0 | 0 |

The integration tests use HTTP servers bound to loopback and shortened timers.
They exercise snapshots, filtered changes, corrections, reconnect after EOF,
`Last-Event-ID`, server retry delays, comment bytes, idle timeout, repeated
503s, backoff, conditional polling, 304 responses, recovery and shutdown.
The unit tests cover the SSE parser, native EventSource event handling,
`watch`, listener removal, iteration and input validation.

Additional local checks passed outside CI.

- Installed the `npm pack` tarball offline in a fresh project. Verified that
  `npm ls --all` listed no transitive dependencies, ran the installed CLI with
  `--help` and compiled a consumer with TypeScript 5.8.3 in strict NodeNext
  mode. The compiled example ran on Node.js 18 and 22.
- Ran the CLI against a local SSE fixture and checked filtered snapshots,
  changes, the User-Agent suffix and SIGINT shutdown.
- In headless Chrome 157, tested the widget at 375 × 720 with simulated SSE
  responses, both with and without native EventSource. Verified the alert
  display, reconnect warning and fallback polling after a 503.
- Used a loopback SSE server and a shortened idle timeout in Chrome. The
  first connection received ID 37 and then only comments. The client switched
  from EventSource to fetch with `last_event_id=37` and stayed connected
  through subsequent keepalives.

## Manual live smoke test

After the offline tests passed, `npm run smoke` opened one unfiltered SSE
connection to `https://api.errata.page/api/v1/stream` on Node.js 22.22.1.
It received a state event and an informational notice, then closed on the
30-second timer. The process exited successfully. No reconnect or fallback
request was needed.

The script fails on connection error, early disconnect or no snapshot.
Run it sparingly. It contacts the public service and is excluded from CI.

```text
> errata-alerts@0.1.0 smoke
> node scripts/smoke.js

2026-12-18T04:37:35.760Z status connecting
2026-12-18T04:37:36.016Z status open
2026-12-18T04:37:36.023Z state updated=2026-12-18T04:37:20.678Z active=4
2026-12-18T04:37:36.024Z notice informational
2026-12-18T04:38:05.778Z status closed
2026-12-18T04:38:05.783Z elapsed=30026ms snapshots=1 changes=0
```
