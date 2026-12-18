import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { AlertStream } from '../index.js';

const snapshot = (...active) => ({ updated: '2026-05-01T09:00:00Z', active });
const bel = { region: 'RU-BEL', state: 'uav' };
const krs = { region: 'RU-KRS', state: 'missile' };
const sse = { 'Content-Type': 'text/event-stream; charset=utf-8' };

function event(type, data, id) {
  const cursor = id === undefined ? '' : `id: ${id}\n`;
  return `${cursor}event: ${type}\ndata: ${JSON.stringify(data)}\n\n`;
}

async function waitFor(check, description) {
  const deadline = performance.now() + 3000;
  while (performance.now() < deadline) {
    const result = check();
    if (result) return result;
    await delay(5);
  }
  assert.fail(`Timed out waiting for ${description}`);
}

// Let each test write individual responses, including intentionally silent streams.
async function fixture(t, timings = {}, regions = ['RU-BEL', 'RU-KRS']) {
  const requests = [];
  const server = createServer((req, res) => {
    const url = new URL(req.url, 'http://127.0.0.1');
    requests.push({ at: performance.now(), url, headers: req.headers, res });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const baseUrl = `http://127.0.0.1:${server.address().port}/api/v1`;
  let client;
  t.after(() => {
    client?.close();
    server.close();
    server.closeAllConnections();
  });
  client = new AlertStream(
    { baseUrl, regions, userAgent: 'offline-test/1' },
    { random: () => 0, ...timings },
  );

  const states = [], changes = [], errors = [], statuses = [];
  client.on('state', state => states.push(state));
  client.on('change', (...args) => changes.push(args));
  client.on('error', error => errors.push(error));
  client.on('status', status => statuses.push(status));

  const calls = path => requests.filter(r => r.url.pathname === `/api/v1/${path}`);
  const request = (path, index = 0) =>
    waitFor(() => calls(path)[index], `GET /${path} #${index + 1}`);
  return { client, server, calls, request, states, changes, errors, statuses };
}

test('applies snapshots and changes, then resumes after EOF using retry and the SSE id', async t => {
  const { client, request, calls, states, changes, errors } = await fixture(t, { retry: 5000 });
  const first = await request('stream');
  assert.equal(first.url.searchParams.get('region'), 'RU-BEL,RU-KRS');
  assert.match(first.headers.accept, /text\/event-stream/);
  assert.match(first.headers['user-agent'], /errata-alerts-js\/\S+ .*offline-test\/1/);
  assert.equal(first.headers['last-event-id'], undefined);
  assert.equal(client.getState('RU-BEL'), undefined, 'unknown before the first snapshot');
  first.res.writeHead(200, sse);
  first.res.write('retry: 100\n\n' + event('state', snapshot(bel)));
  await waitFor(() => states.length, 'initial state');
  assert.deepEqual(states[0].active, [bel]);
  assert.equal(client.state.get('RU-BEL'), 'uav');
  assert.equal(client.state.get('RU-KRS'), 'clear');
  assert.equal(client.getState('UA-43'), undefined, 'outside the watched regions');

  const record = { region: 'RU-BEL', from: 'uav', to: 'uav+missile', n: 1371 };
  first.res.write(event('change', record, 42) + event('notice', { type: 'resume_gap' }));
  await waitFor(() => changes.length, 'change');
  assert.deepEqual(changes, [['RU-BEL', 'uav', 'uav+missile', record]]);
  assert.equal(client.getState('RU-BEL'), 'uav+missile');

  const ended = performance.now();
  first.res.end();
  const second = await request('stream', 1);
  assert.ok(second.at - ended >= 90, 'honor the server retry delay');
  assert.equal(second.headers['last-event-id'], '42');
  second.res.writeHead(200, sse).write(event('state', snapshot(krs)));
  await waitFor(() => states.length === 2, 'replacement snapshot');
  assert.equal(client.getState('RU-BEL'), 'clear');
  assert.equal(client.getState('RU-KRS'), 'missile');
  assert.equal(changes.length, 1);
  assert.equal(calls('active').length, 0, 'clean EOF should not trigger polling');
  assert.deepEqual(errors, []);
});

test('all-region streams keep the last good snapshot if a later one is invalid', async t => {
  const { client, request, states, errors } = await fixture(t, {}, []);
  const { url, res } = await request('stream');
  assert.equal(url.searchParams.has('region'), false);
  res.writeHead(200, sse);
  res.write(event('state', snapshot(krs)));
  res.write(event('state', snapshot(bel, { ...krs, state: 'invalid' })));
  await waitFor(() => errors.length, 'invalid state error');
  assert.deepEqual(states, [snapshot(krs)]);
  assert.equal(client.getState('RU-KRS'), 'missile');
  assert.equal(client.getState('RU-BEL'), 'clear');
  res.write(event('state', snapshot()));
  await waitFor(() => states.length === 2, 'next valid snapshot');
  assert.equal(client.getState('RU-KRS'), 'clear');
});

test('uses correction targets and looks up a region when the target is missing', async t => {
  const { client, request, changes, errors } = await fixture(t);
  const { res } = await request('stream');
  res.writeHead(200, sse);
  res.write(event('state', snapshot(krs)));
  const clear = { region: 'RU-KRS', from: 'missile', to: 'clear' };
  res.write(event('provisional_cleared', clear, 10));
  await waitFor(() => changes.length, 'provisional clear');
  assert.deepEqual(changes[0], ['RU-KRS', 'missile', 'clear', clear]);
  assert.equal(client.getState('RU-KRS'), 'clear');

  res.write(event('retraction', { region: 'RU-BEL' }, 11));
  const lookup = await request('region');
  assert.equal(lookup.url.searchParams.get('region'), 'RU-BEL');
  assert.match(lookup.headers['user-agent'], /offline-test\/1/);
  lookup.res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(bel));
  await waitFor(() => client.getState('RU-BEL') === 'uav', 'corrected region state');

  res.write(event('retraction', { region: 'RU-BEL' }, 12));
  const stale = await request('region', 1);
  res.write(event('change', { region: 'RU-BEL', from: 'uav', to: 'missile' }, 13));
  await waitFor(() => stale.res.destroyed, 'newer change to cancel the pending correction');
  assert.equal(client.getState('RU-BEL'), 'missile');
  assert.deepEqual(errors, []);
});

test('every byte resets the idle timer, then silence causes a reconnect', async t => {
  const { request, calls, errors } = await fixture(t, { idleTimeout: 200, retry: 45 });
  const { res } = await request('stream');
  res.writeHead(200, sse);
  res.write(': keepalive\n\n');
  // Spread one unfinished comment over more than an idle timeout.
  for (const fragment of [':', ' keep', 'alive', ' ', ' ']) {
    await delay(55);
    res.write(fragment);
  }
  const lastByte = performance.now();
  assert.equal(calls('stream').length, 1);
  const next = await request('stream', 1);
  assert.ok(next.at - lastByte >= 185, 'reconnected too soon after the last bytes');
  assert.ok(res.destroyed);
  assert.match(errors[0].message, /idle|timeout/i);
});

test('503 triggers rate-limited conditional polling until the stream recovers', async t => {
  const pollInterval = 120;
  const retry = 220;
  const { client, server, request, calls, states, errors, statuses } =
    await fixture(t, { pollInterval, retry }, ['RU-BEL']);
  const first = await request('stream');
  server.on('request', (req, res) => {
    if (!req.url.startsWith('/api/v1/active')) return;
    if (calls('active').length === 1) {
      res.writeHead(200, { 'Content-Type': 'application/json', ETag: '"v1"' });
      res.end(JSON.stringify(snapshot(bel, krs)));
    } else {
      res.writeHead(304).end();
    }
  });
  const failed = performance.now();
  first.res.writeHead(503).end();
  const poll = await request('active');
  assert.match(poll.headers['user-agent'], /offline-test\/1/);
  assert.equal(poll.headers['if-none-match'], undefined);
  await waitFor(() => states.length, 'poll result');
  assert.deepEqual(states[0].active, [bel]);
  assert.equal(client.getState('RU-BEL'), 'uav');
  assert.equal(client.state.has('RU-KRS'), false);
  const conditional = await request('active', 1);
  assert.equal(conditional.headers['if-none-match'], '"v1"');

  const second = await request('stream', 1);
  assert.ok(second.at - failed >= retry - 10, 'retry after 503 must back off');
  assert.match(errors[0].message, /503/);
  assert.ok(statuses.includes('polling'));
  const failedAgain = performance.now();
  second.res.writeHead(503).end();
  const recovered = await request('stream', 2);
  assert.ok(recovered.at - failedAgain >= 2 * retry - 10, 'consecutive failures double the delay');
  assert.equal(states.length, 1, '304 must not emit another snapshot');
  recovered.res.writeHead(200, sse).write(event('state', snapshot()));
  await waitFor(() => states.length === 2, 'recovered stream state');
  assert.equal(client.getState('RU-BEL'), 'clear');
  assert.equal(statuses.at(-1), 'open');
  const polls = calls('active');
  for (let i = 1; i < polls.length; i++) {
    assert.ok(polls[i].at - polls[i - 1].at >= pollInterval - 20, 'polled too frequently');
  }
  await delay(pollInterval * 2);
  assert.equal(calls('active').length, polls.length, 'polling continued after recovery');
});

test('close aborts an open stream and prevents further requests', async t => {
  const { client, request, calls, states, statuses, errors } =
    await fixture(t, { retry: 30, idleTimeout: 90 });
  const { res } = await request('stream');
  res.writeHead(200, sse).write(event('state', snapshot()));
  await waitFor(() => states.length, 'open stream');
  client.close();
  client.close();
  await waitFor(() => res.destroyed, 'server-side disconnect');
  await delay(150);
  assert.equal(statuses.at(-1), 'closed');
  assert.equal(calls('stream').length, 1);
  assert.equal(calls('active').length, 0);
  assert.deepEqual(errors, []);
});

test('async iteration preserves event order and breaking closes the stream', { timeout: 3000 }, async t => {
  const { client, request, statuses } = await fixture(t);
  const { res } = await request('stream');
  const initial = snapshot(bel);
  const notice = { type: 'resume_gap' };
  const record = { region: 'RU-BEL', from: 'uav', to: 'clear' };
  res.writeHead(200, sse);
  res.write(event('state', initial) + event('notice', notice) + event('change', record, 98));
  const messages = [];
  for await (const message of client) {
    if (message.type !== 'status') messages.push(message);
    if (message.type === 'change') break;
  }
  assert.deepEqual(messages, [
    { type: 'state', snapshot: initial },
    { type: 'notice', notice },
    { type: 'change', region: 'RU-BEL', oldState: 'uav', newState: 'clear', record },
  ]);
  assert.equal(statuses.at(-1), 'closed');
  await waitFor(() => res.destroyed, 'iterator disconnect');
});
