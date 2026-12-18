#!/usr/bin/env node
import { AlertStream } from '../index.js';

const help = `Usage: errata-alerts [--region CODE[,CODE...]] ...

Watch air alerts for all regions or repeat --region to select specific regions.
Snapshots and changes go to stdout. Connection messages go to stderr.
Press Ctrl+C to stop.

  errata-alerts --region RU-BEL
  errata-alerts --region RU-BEL,RU-KRS --region RU-LIP

  -h, --help    Show this help

This is not an official warning system. Follow local authorities.`;

function parseRegions(args) {
  const regions = new Set();
  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    if (arg !== '--region' && !arg.startsWith('--region=')) {
      throw new Error(`Unknown argument ${arg}`);
    }
    const value = arg === '--region' ? args[++i] : arg.slice('--region='.length);
    if (!value || value.startsWith('-')) throw new Error('--region requires a region code');
    for (const part of value.split(',')) {
      const code = part.trim().toUpperCase();
      if (!code) throw new Error('Empty region code in --region');
      regions.add(code);
    }
  }
  return [...regions];
}

function report(time, region, state, record) {
  const details = [record?.source, record?.stale && 'stale'].filter(Boolean).join(', ');
  console.log([time ?? record?.last, region, state, details && `(${details})`].filter(Boolean).join(' '));
}

let stream;
function stop() {
  stream?.close();
}

// A downstream reader such as head can close the pipe before the next update.
function onOutputError(error) {
  stop();
  if (error.code !== 'EPIPE') throw error;
}
process.stdout.on('error', onOutputError);
process.stderr.on('error', onOutputError);

function watch(regions) {
  stream = new AlertStream({ regions, userAgent: 'errata-alerts-cli' });
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
  stream.on('status', status => console.error(`errata-alerts: ${status}`));
  stream.on('error', error => console.error(`errata-alerts: ${error.message}`));
  stream.on('state', ({ updated, active }) => {
    const records = new Map(active.map(record => [record.region, record]));
    const codes = regions.length ? regions : [...records.keys()];
    if (!codes.length) console.log([updated, 'No active alerts reported'].filter(Boolean).join(' '));
    for (const code of codes) {
      report(updated, code, stream.getState(code), records.get(code));
    }
  });
  stream.on('change', (region, oldState, newState, record) => {
    const change = oldState == null ? newState : `${oldState} -> ${newState}`;
    report(record.at, region, change, record);
  });
}

const args = process.argv.slice(2);
if (args.includes('--help') || args.includes('-h')) {
  console.log(help);
} else {
  try {
    watch(parseRegions(args));
  } catch (error) {
    stop();
    console.error(`errata-alerts: ${error.message}\nRun errata-alerts --help for usage.`);
    process.exitCode = 1;
  }
}
