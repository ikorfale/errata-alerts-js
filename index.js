import { Connection } from './connection.js';

function code(value) {
  const region = typeof value === 'string' && value.trim().toUpperCase();
  if (!/^[A-Z]{2}-[A-Z0-9]{1,4}$/.test(region)) {
    throw new TypeError(`Invalid region code: ${value}`);
  }
  return region;
}

function stateValue(value) {
  if (!['clear', 'uav', 'missile', 'uav+missile'].includes(value)) {
    throw new TypeError(`Invalid alert state: ${value}`);
  }
  return value;
}

export class AlertStream {
  state = new Map();
  #regions;
  #connection;
  #status;
  #hasSnapshot = false;
  #listeners = new Map();
  #iterators = new Set();
  #lookups = new Map();

  constructor({ regions = [], userAgent, baseUrl } = {}, timing) {
    this.#regions = new Set(regions.map(code));
    this.#connection = new Connection({ regions: [...this.#regions], userAgent, baseUrl }, {
      status: status => this.#setStatus(status),
      event: (type, data) => this.#receive(type, data),
      error: error => this.#emit({ type: 'error', error }, error),
    }, timing);
    // Give callers the rest of this turn to attach listeners before connecting.
    queueMicrotask(() => this.#connection.start());
  }

  get status() {
    return this.#status ?? 'connecting';
  }

  getState(region) {
    region = code(region);
    if (!this.#watches(region)) return undefined;
    return this.state.get(region) ?? (this.#hasSnapshot ? 'clear' : undefined);
  }

  #watches(region) {
    return !this.#regions.size || this.#regions.has(region);
  }

  on(type, listener) {
    if (typeof listener !== 'function') throw new TypeError('Expected a listener function');
    if (!this.#listeners.has(type)) this.#listeners.set(type, new Set());
    this.#listeners.get(type).add(listener);
    return this;
  }

  off(type, listener) {
    this.#listeners.get(type)?.delete(listener);
    return this;
  }

  #emit(event, ...args) {
    for (const push of this.#iterators) push(event);
    for (const listener of this.#listeners.get(event.type) ?? []) {
      try {
        listener(...args);
      } catch (error) {
        // A faulty listener must not tear down the transport or skip other listeners.
        if (event.type === 'error') queueMicrotask(() => { throw error; });
        else this.#emit({ type: 'error', error }, error);
      }
    }
  }

  #setStatus(status) {
    if (this.#status === status || this.#status === 'closed') return;
    this.#status = status;
    this.#emit({ type: 'status', status }, status);
  }

  #receive(type, data) {
    if (type === 'notice') {
      this.#emit({ type, notice: data }, data);
    } else if (type === 'state') {
      // Validate the entire snapshot before changing the live map.
      const active = data.active.filter(item => this.#watches(code(item.region)));
      const next = new Map();
      for (const region of this.#regions) next.set(region, 'clear');
      for (const item of active) next.set(code(item.region), stateValue(item.state));
      this.#cancelLookups();
      this.state.clear();
      for (const [region, state] of next) this.state.set(region, state);
      this.#hasSnapshot = true;
      const snapshot = { ...data, active };
      if ('count' in snapshot) snapshot.count = active.length;
      this.#emit({ type, snapshot }, snapshot);
    } else {
      const region = code(data.region);
      if (!this.#watches(region)) return;
      this.#lookups.get(region)?.abort();
      this.#lookups.delete(region);
      if (type !== 'change' && data.to == null) this.#refresh(region, data);
      else this.#change(region, stateValue(data.to), data);
    }
  }

  #change(region, newState, record) {
    const oldState = this.getState(region) ?? record.from;
    this.state.set(region, newState);
    this.#emit({ type: 'change', region, oldState, newState, record }, region, oldState, newState, record);
  }

  async #refresh(region, record) {
    const controller = new AbortController();
    this.#lookups.set(region, controller);
    try {
      const url = this.#connection.url('region', region);
      const { body } = await this.#connection.json(url, controller);
      // A later snapshot or change takes precedence over a slow correction.
      if (this.#lookups.get(region) !== controller) return;
      if (body.region != null && body.region !== region) throw new Error('Region lookup mismatch');
      this.#change(region, stateValue(body.state), record);
    } catch (error) {
      if (this.#lookups.get(region) === controller) this.#emit({ type: 'error', error }, error);
    } finally {
      if (this.#lookups.get(region) === controller) this.#lookups.delete(region);
    }
  }

  #cancelLookups() {
    for (const controller of this.#lookups.values()) controller.abort();
    this.#lookups.clear();
  }

  close() {
    if (this.#connection.closed) return;
    this.#connection.close();
    this.#cancelLookups();
    this.#setStatus('closed');
    this.#listeners.clear();
    this.#iterators.clear();
  }

  [Symbol.asyncIterator]() {
    const queue = [], waiting = [];
    let done = this.#connection.closed;
    const finish = () => {
      done = true;
      for (const resolve of waiting.splice(0)) resolve({ done: true });
    };
    const push = value => {
      const item = { value, done: false };
      if (waiting.length) waiting.shift()(item);
      else queue.push(item);
      if (value.type === 'status' && value.status === 'closed') finish();
    };
    if (!done) this.#iterators.add(push);
    return {
      next() {
        if (queue.length) return Promise.resolve(queue.shift());
        if (done) return Promise.resolve({ done: true });
        return new Promise(resolve => waiting.push(resolve));
      },
      return: async () => {
        this.#iterators.delete(push);
        queue.length = 0;
        finish();
        this.close();
        return { done: true };
      },
      [Symbol.asyncIterator]() { return this; },
    };
  }
}

// A snapshot includes watched regions whose alerts ended while disconnected.
export function watch(regions, listener, options) {
  const codes = [...new Set((Array.isArray(regions) ? regions : [regions]).map(code))];
  if (!codes.length || typeof listener !== 'function') {
    throw new TypeError('watch requires at least one region and a listener');
  }
  const stream = new AlertStream({ ...options, regions: codes });
  stream.on('state', () => {
    for (const region of codes) listener(region, stream.getState(region));
  });
  stream.on('change', (region, _, state) => listener(region, state));
  return stream;
}
