import assert from 'node:assert/strict';
import test from 'node:test';
import { readSSE } from '../sse.js';

const encode = text => new TextEncoder().encode(text);

async function parse(...chunks) {
  const body = new ReadableStream({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(chunk);
      controller.close();
    },
  });
  const result = { events: [], ids: [], retries: [], activity: 0 };
  await readSSE(body, {
    onEvent: event => result.events.push(event),
    onId: id => result.ids.push(id),
    onRetry: ms => result.retries.push(ms),
    onBytes: () => result.activity++,
  });
  assert.equal(body.locked, false);
  return result;
}

test('handles split BOM, UTF-8, CRLF, bare CR and LF, even one byte at a time', async () => {
  const bytes = encode('\uFEFFevent: change\r\n: keepalive\rid: 23\ndata: Київ\r\ndata:  a:b\r\r');
  const expected = [{ type: 'change', data: 'Київ\n a:b', id: '23' }];
  assert.deepEqual((await parse(bytes)).events, expected);
  const chunks = Array.from(bytes, byte => Uint8Array.of(byte));
  const result = await parse(...chunks);
  assert.deepEqual(result.events, expected);
  assert.deepEqual(result.ids, ['23']);
  assert.equal(result.activity, bytes.length);
});

test('reports comment and partial bytes, skips empty chunks, and validates retry lines', async () => {
  const result = await parse(
    encode(': keepalive\n\n'), encode(''), encode('ret'),
    encode('ry: 01000\nretry: -1\nretry: +2\nretry: 3.5\nretry:  4\nretry:\nretry: 0\n'),
  );
  assert.deepEqual(result, { events: [], ids: [], retries: [1000, 0], activity: 3 });
});

test('dispatches only data blocks, clears event types, and distinguishes empty data', async () => {
  const result = await parse(encode(
    'event: unused\nData: ignored\n\ndata\n\nevent: old\nevent:\ndata:\ndata:\n\n',
  ));
  assert.deepEqual(result.events, [
    { type: 'message', data: '', id: undefined },
    { type: 'message', data: '\n', id: undefined },
  ]);
});

test('commits only complete IDs, including ID-only blocks and resets', async () => {
  const result = await parse(encode(
    'id: 1\nid: 2\nid: bad\0id\n\ndata: snapshot\n\nid\ndata: reset\n\nid: 3\ndata: truncated\n',
  ));
  assert.deepEqual(result.ids, ['2', '']);
  assert.deepEqual(result.events, [
    { type: 'message', data: 'snapshot', id: undefined },
    { type: 'message', data: 'reset', id: '' },
  ]);
});

test('abort interrupts a pending read and releases the reader', async () => {
  const controller = new AbortController();
  const reason = new Error('idle timeout');
  let canceled;
  const body = new ReadableStream({ cancel(error) { canceled = error; } });
  const reading = readSSE(body, { signal: controller.signal });
  controller.abort(reason);
  await assert.rejects(reading, error => error === reason);
  assert.equal(canceled, reason);
  assert.equal(body.locked, false);
});

test('abort in a callback stops dispatch within the same chunk', async () => {
  const controller = new AbortController();
  const events = [];
  const body = new ReadableStream({
    start(source) { source.enqueue(encode('data: 1\n\ndata: 2\n\n')); },
  });
  await assert.rejects(readSSE(body, {
    signal: controller.signal,
    onEvent({ data }) {
      events.push(data);
      controller.abort();
    },
  }), { name: 'AbortError' });
  assert.deepEqual(events, ['1']);
  assert.equal(body.locked, false);
});

test('a callback failure cancels the body and propagates the original error', async () => {
  const reason = new Error('handler failed');
  let canceled;
  const body = new ReadableStream({
    start(source) { source.enqueue(encode('data: 1\n\n')); },
    cancel(error) { canceled = error; },
  });
  await assert.rejects(readSSE(body, {
    onEvent() { throw reason; },
  }), error => error === reason);
  assert.equal(canceled, reason);
  assert.equal(body.locked, false);
});
