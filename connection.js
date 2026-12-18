import { readSSE } from './sse.js';

const userAgent = 'errata-alerts-js/0.1.0 (+https://github.com/ikorfale/errata-alerts-js)';
const isNode = typeof process !== 'undefined' && !!process.versions?.node;
const events = ['state', 'notice', 'change', 'retraction', 'provisional_cleared'];

function checkResponse(response, endpoint) {
  if (!response.ok) {
    response.body?.cancel().catch(() => {});
    throw new Error(`${endpoint} returned HTTP ${response.status}`);
  }
}

// One connection owns both transports. Only a failed stream starts the fallback.
export class Connection {
  closed = false;
  lastId = '';
  failures = 0;
  nextPoll = 0;

  constructor(options, callbacks, timing = {}) {
    this.base = new URL(options.baseUrl ?? 'https://api.errata.page/api/v1');
    if (!this.base.pathname.endsWith('/')) this.base.pathname += '/';
    this.regions = options.regions.join(',');
    this.callbacks = callbacks;
    this.headers = isNode ? { 'User-Agent': [userAgent, options.userAgent].filter(Boolean).join(' ') } : {};
    // Reject invalid app names before starting the retry loop.
    if (isNode) new Headers(this.headers);
    this.idleTimeout = timing.idleTimeout ?? 60_000;
    this.pollInterval = timing.pollInterval ?? 60_000;
    this.retry = timing.retry ?? 10_000;
    this.random = timing.random ?? Math.random;
    this.NativeSource = timing.EventSource ?? (!isNode && globalThis.EventSource);
  }

  url(endpoint, region = this.regions) {
    const url = new URL(endpoint, this.base);
    if (region) url.searchParams.set('region', region);
    return url;
  }

  start() {
    if (this.closed) return;
    this.callbacks.status('connecting');
    if (this.closed) return;
    if (this.NativeSource) this.openNative();
    else this.openFetch();
  }

  opened() {
    this.stopPolling();
    this.callbacks.status('open');
  }

  receive(type, data) {
    if (this.closed || !events.includes(type)) return;
    try {
      this.callbacks.event(type, JSON.parse(data));
      if (type === 'state') this.failures = 0;
      if (type !== 'notice') this.etag = null;
    } catch (error) {
      this.callbacks.error(error);
    }
  }

  openNative() {
    // EventSource handles retry: and Last-Event-ID on an ordinary server close.
    // It hides comment bytes. After a quiet minute switch once to a byte reader.
    const switchToFetch = error => {
      clearTimeout(this.watchdog);
      this.source?.close();
      this.source = null;
      if (this.closed) return;
      if (error) this.reconnect(error);
      else {
        this.callbacks.status('reconnecting');
        this.openFetch();
      }
    };
    const activity = () => {
      clearTimeout(this.watchdog);
      this.watchdog = setTimeout(() => switchToFetch(), this.idleTimeout);
    };
    try {
      const source = this.source = new this.NativeSource(this.url('stream').href);
      let wasOpen = false;
      activity();
      source.onopen = () => {
        if (this.source !== source) return;
        wasOpen = true;
        activity();
        this.opened();
      };
      source.onerror = () => {
        if (this.source !== source) return;
        if (wasOpen && source.readyState === 0) {
          wasOpen = false;
          activity();
          this.callbacks.status('reconnecting');
        } else {
          switchToFetch(new Error('EventSource connection failed'));
        }
      };
      for (const type of events) {
        source.addEventListener(type, event => {
          if (this.source !== source) return;
          activity();
          this.lastId = event.lastEventId;
          this.receive(type, event.data);
        });
      }
    } catch (error) {
      switchToFetch(error);
    }
  }

  async openFetch() {
    if (this.closed) return;
    const controller = this.stream = new AbortController();
    const signal = controller.signal;
    const activity = () => {
      clearTimeout(this.watchdog);
      this.watchdog = setTimeout(() => {
        controller.abort(new Error(`Stream idle timeout after ${this.idleTimeout} ms without bytes`));
      }, this.idleTimeout);
    };
    const url = this.url('stream');
    const headers = { ...this.headers, Accept: 'text/event-stream' };
    if (this.lastId) {
      if (isNode) headers['Last-Event-ID'] = this.lastId;
      else url.searchParams.set('last_event_id', this.lastId);
    }
    let failure;
    try {
      activity();
      const response = await fetch(url, { headers, signal, cache: 'no-store' });
      checkResponse(response, 'stream');
      if (!response.body || !/^text\/event-stream\s*(;|$)/i.test(response.headers.get('content-type'))) {
        throw new Error('Expected a text/event-stream response');
      }
      this.opened();
      await readSSE(response.body, {
        signal,
        onBytes: activity,
        onId: id => { this.lastId = id; },
        onRetry: ms => { this.retry = ms; },
        onEvent: event => this.receive(event.type, event.data),
      });
    } catch (error) {
      failure = signal.reason ?? error;
    } finally {
      clearTimeout(this.watchdog);
      controller.abort();
      this.stream = null;
    }
    if (!this.closed) this.reconnect(failure);
  }

  reconnect(error) {
    let delay = this.retry;
    if (error) {
      this.callbacks.error(error);
      if (this.closed) return;
      // Reserve room for 0–25% jitter even when retries reach the minute cap.
      const base = Math.min(48_000, Math.max(1, delay) * 2 ** this.failures++);
      delay = Math.min(60_000, Math.max(delay, base * (1 + this.random() / 4)));
      this.callbacks.status('polling');
      this.schedulePoll();
    } else {
      this.callbacks.status('reconnecting');
    }
    if (!this.closed) this.retryTimer = setTimeout(() => this.openFetch(), delay);
  }

  schedulePoll() {
    if (this.closed || this.pollTimer || this.pollRequest) return;
    this.pollTimer = setTimeout(() => this.poll(), Math.max(0, Math.ceil(this.nextPoll - performance.now())));
  }

  async poll() {
    this.pollTimer = null;
    this.nextPoll = performance.now() + this.pollInterval;
    const controller = this.pollRequest = new AbortController();
    const headers = this.etag ? { 'If-None-Match': this.etag } : {};
    try {
      const result = await this.json(this.url('active'), controller, headers);
      if (result && !controller.signal.aborted) {
        this.callbacks.event('state', result.body);
        this.etag = result.etag;
      }
    } catch (error) {
      if (this.pollRequest === controller) this.callbacks.error(error);
    } finally {
      if (this.pollRequest === controller) {
        this.pollRequest = null;
        this.schedulePoll();
      }
    }
  }

  async json(url, controller, headers = {}) {
    const timeout = setTimeout(() => controller.abort(new Error('Request timed out')), this.idleTimeout);
    try {
      const response = await fetch(url, {
        headers: { ...this.headers, ...headers }, signal: controller.signal, cache: 'no-store',
      });
      if (response.status === 304) return null;
      checkResponse(response, url.pathname);
      return { body: await response.json(), etag: response.headers.get('etag') };
    } finally {
      clearTimeout(timeout);
    }
  }

  stopPolling() {
    clearTimeout(this.pollTimer);
    this.pollTimer = null;
    this.pollRequest?.abort();
    this.pollRequest = null;
  }

  close() {
    this.closed = true;
    clearTimeout(this.watchdog);
    clearTimeout(this.retryTimer);
    this.source?.close();
    this.source = null;
    this.stream?.abort();
    this.stopPolling();
  }
}
