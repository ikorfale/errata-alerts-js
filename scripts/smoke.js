// Manual, single-connection check. Never run this from the offline test suite.
import { AlertStream } from '../index.js';

const started = Date.now();
const log = (...args) => console.log(new Date().toISOString(), ...args);
let snapshots = 0, changes = 0;
const stream = new AlertStream({ userAgent: 'smoke-test' });
const timer = setTimeout(() => {
  stream.close();
  log(`elapsed=${Date.now() - started}ms snapshots=${snapshots} changes=${changes}`);
  if (!snapshots) process.exitCode = 1;
}, 30_000);

function fail(message) {
  clearTimeout(timer);
  log(message);
  process.exitCode = 1;
  stream.close();
}

stream.on('status', status => {
  log('status', status);
  if (status === 'reconnecting') fail('Stream ended early');
});
stream.on('error', error => fail(`${error.message} ${error.cause?.message ?? ''}`.trim()));
stream.on('notice', notice => log('notice', notice.type ?? 'informational'));
stream.on('state', snapshot => {
  snapshots++;
  log('state', `updated=${snapshot.updated} active=${snapshot.active.length}`);
});
stream.on('change', (region, before, after) => {
  changes++;
  log('change', region, before, '->', after);
});
