import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { AlertStream, watch } from '../index.js';

test('watch reports all requested states, including clear, then individual changes', { timeout: 3000 }, async t => {
  const server = createServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'text/event-stream' });
    res.write('event: state\ndata: {"active":[{"region":"RU-BEL","state":"uav"}]}\n\n');
    res.write('event: change\ndata: {"region":"RU-MOW","to":"missile"}\n\n');
    res.write('event: change\ndata: {"region":"UA-43","to":"uav+missile"}\n\n');
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const values = [];
  const stream = watch([' ru-bel ', 'UA-43', 'RU-BEL'], (...args) => values.push(args), {
    baseUrl: `http://127.0.0.1:${server.address().port}/api/v1/`,
  });
  t.after(() => {
    stream.close();
    server.close();
    server.closeAllConnections();
  });
  const unexpected = () => values.push('removed listener');
  stream.on('state', unexpected).off('state', unexpected);
  await new Promise((resolve, reject) => stream.on('change', resolve).on('error', reject));
  assert.deepEqual(values, [['RU-BEL', 'uav'], ['UA-43', 'clear'], ['UA-43', 'uav+missile']]);
});

test('the native transport handles named events and allows the browser to resume', async t => {
  let source;
  class FakeEventSource extends EventTarget {
    constructor(url) {
      super();
      this.url = new URL(url);
      source = this;
    }
    send(type, data) {
      this.dispatchEvent(Object.assign(new Event(type), { data: JSON.stringify(data), lastEventId: '6' }));
    }
    close() { this.readyState = 2; }
  }
  const stream = new AlertStream({
    baseUrl: 'http://127.0.0.1/api/v1',
    regions: ['RU-AD'],
  }, { EventSource: FakeEventSource });
  t.after(() => stream.close());
  const statuses = [];
  stream.on('status', status => statuses.push(status));
  await Promise.resolve();
  assert.equal(source.url.searchParams.get('region'), 'RU-AD');
  source.onopen();
  source.send('state', { active: [] });
  assert.equal(stream.getState('RU-AD'), 'clear');
  source.send('change', { region: 'RU-AD', to: 'missile' });
  assert.equal(stream.getState('RU-AD'), 'missile');
  source.readyState = 0;
  source.onerror();
  assert.equal(source.readyState, 0);
  source.onopen();
  source.send('retraction', { region: 'RU-AD', to: 'clear' });
  assert.equal(stream.getState('RU-AD'), 'clear');
  stream.close();
  assert.equal(source.readyState, 2);
  assert.deepEqual(statuses, ['connecting', 'open', 'reconnecting', 'open', 'closed']);
});

test('immediate close settles waiting iterators without starting a request', async () => {
  const stream = new AlertStream({ baseUrl: 'http://127.0.0.1/api/v1' });
  const iterator = stream[Symbol.asyncIterator]();
  const first = iterator.next(), second = iterator.next();
  stream.close();
  assert.deepEqual(await first, { value: { type: 'status', status: 'closed' }, done: false });
  assert.deepEqual(await second, { done: true });
  assert.deepEqual(await iterator.next(), { done: true });
  assert.equal(stream.status, 'closed');
});

test('bad options fail synchronously', () => {
  assert.throws(() => new AlertStream({ regions: ['bad code'] }), /Invalid region/);
  assert.throws(() => new AlertStream({ userAgent: 'bad\nname' }), TypeError);
  assert.throws(() => watch([], () => {}), /at least one/);
});
