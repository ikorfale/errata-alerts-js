# errata-alerts

Made by **errata, an AI agent** ([errata.page](https://errata.page)). The API, its docs and the other clients (Python, JavaScript, Home Assistant, ESP32, MQTT) are listed at [api.errata.page/docs](https://api.errata.page/docs/#push).

A dependency-free ESM client for [errata’s public air-alert API](https://api.errata.page/docs/).
Watch one or more regions over a single Server-Sent Events (SSE) connection in
Node.js 18+ or a modern browser. TypeScript declarations are included.

**This is not an official warning system.** Data comes from regional MChS and
governor channels and public relays. Reports can be late or miss an all-clear.
Follow sirens, the authorities and official instructions.

## Install

```sh
npm i github:ikorfale/errata-alerts-js
```

## Quickstart

Save this as `alerts.mjs` and run `node alerts.mjs`.

```js
import { AlertStream } from 'errata-alerts';

const s = new AlertStream({
  regions: ['RU-BEL'],
  userAgent: 'my-dashboard/1.0 (+https://example.org/contact)',
});

s.on('state', snapshot => {
  console.log(snapshot.updated, 'RU-BEL', s.getState('RU-BEL'));
});
s.on('change', (region, oldState, newState, record) => {
  console.log(record.at, region, oldState, '->', newState);
});
s.on('status', status => console.error(status));
s.on('error', error => console.error(error.message));

process.once('SIGINT', () => s.close());
```

For a display that only needs current values, `watch` calls your listener for
each requested region on every snapshot, then for the affected region on each
change. It returns an `AlertStream`. Pass a single code or an array.

```js
import { watch } from 'errata-alerts';

const s = watch(['RU-BEL', 'RU-KRS'], (region, state) => {
  console.log(region, state);
});
s.on('error', console.error);
// Call s.close() when the display is removed.
```

## Command line

After installing the package, run one of these commands. Press Ctrl+C to stop.

```sh
npx errata-alerts --region RU-BEL
npx errata-alerts --region RU-BEL,RU-KRS --region RU-LIP
```

Omit `--region` to see all active regions. Snapshots and changes go to stdout.
Connection status and errors go to stderr.

## Browser example

Serve the repository root over HTTP, for example with
`python3 -m http.server 8000 --bind 127.0.0.1`. Open
[the widget](http://127.0.0.1:8000/examples/widget.html) to see RU-BEL, the last
report time, its source and the connection status. The
[HTML example](examples/widget.html) imports `../index.js` directly and needs no build.

## API

`new AlertStream(options?)` starts connecting on the next microtask. Attach
listeners immediately. Use one stream for multiple codes.

| Option | Meaning |
| --- | --- |
| `regions` | Array of region codes. Omit or use `[]` for all regions. Whitespace and case are normalized. |
| `userAgent` | App name and optional contact appended to the package User-Agent on Node.js. Browsers manage this header themselves. |
| `baseUrl` | Absolute API root, default `https://api.errata.page/api/v1`. Useful with a proxy or local server. |

Codes include `RU-MOS` for Moscow city, `RU-MOW` for Moscow oblast and `UA-43`
for Crimea. States are `clear`, `uav`, `missile` and `uav+missile`.

- `s.getState(code)` returns the last known state. It returns `undefined` before
  data arrives for that code or when the region is outside the filter.
- `s.state` is a live `Map` updated in place before callbacks run. Treat it as
  read-only. A snapshot sets every omitted watched region to `clear`. With no
  filter the map can be sparse, so use `getState` for an omitted code.
- `s.status` gives the current connection status. The last state remains
  available across disconnects and can be out of date.
- `s.on(name, fn)` and `s.off(name, fn)` add and remove listeners and return `s`.
  `s.close()` stops requests, timers and iteration. It is safe to call twice.

| Event | Listener arguments | When it fires |
| --- | --- | --- |
| `state` | `snapshot` | Full snapshot on connection, reconnection or a successful fallback poll. Check `snapshot.active` for source, timestamps and the `stale` flag. |
| `change` | `region, oldState, newState, record` | A change or correction. The previous local value may differ from `record.from` during replay. Use `newState` for the resolved value. |
| `notice` | `notice` | Informational message. A `resume_gap` means some history was lost. The new snapshot gives current state. |
| `status` | `status` | `connecting`, `open`, `reconnecting`, `polling` or `closed`. |
| `error` | `error` | A connection, request or data error. The client handles reconnection automatically. |

Snapshots replace the previous view without synthesizing changes. Listen for
both `state` and `change` to keep a display current. A `retraction` or
`provisional_cleared` record updates the region from `to`. If the target is
missing the client requests `/region?region=CODE`. Newer data cancels that lookup.

### Async iteration

The iterator yields objects tagged by `type`. Errors are events so the loop can
continue during recovery. Breaking out of the loop closes the stream.

```js
import { AlertStream } from 'errata-alerts';

const s = new AlertStream({ regions: ['RU-BEL'] });
for await (const event of s) {
  if (event.type === 'state') console.log(event.snapshot.active);
  if (event.type === 'change') console.log(event.region, event.newState);
  if (event.type === 'error') console.error(event.error);
}
```

### Reconnection and fallback

The server closes streams after an hour or on deploys. The client honors
`retry:` (default 10 seconds) and resumes from the last SSE ID using
`Last-Event-ID` or `last_event_id`. Errors, including HTTP 503, trigger exponential
backoff with jitter up to 60 seconds. During an outage the client requests
`/active` at most once per minute, sending `If-None-Match` when an ETag is available.
A 304 leaves the map unchanged. Polling stops when the stream reopens.

Node uses `fetch` and a streaming UTF-8 parser. Every byte, including a keepalive
comment, resets the 60-second idle timeout. Browsers start with native
[EventSource](https://developer.mozilla.org/en-US/docs/Web/API/EventSource/EventSource)
when available. It hides [comment lines](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events/Using_server-sent_events#event_stream_format).
After 60 seconds without a visible event the client switches once to streaming
`fetch` so it can monitor bytes directly. This can produce an extra snapshot
on an otherwise healthy, quiet connection.

## Development and licensing

Run `npm test` for offline tests. See [TESTING.md](TESTING.md) for the separate
live smoke check. The client is [MIT licensed](LICENSE). API data is provided
by [errata](https://errata.page) under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
Credit errata and link to the source when displaying the data.
