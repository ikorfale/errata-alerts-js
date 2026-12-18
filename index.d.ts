export type AlertState = 'clear' | 'uav' | 'missile' | 'uav+missile';
export type StreamStatus = 'connecting' | 'open' | 'reconnecting' | 'polling' | 'closed';

export interface AlertStreamOptions {
  /** Omit or pass an empty list for all regions. */
  regions?: readonly string[];
  /** App name and optional contact to append to the Node.js User-Agent. */
  userAgent?: string;
  /** Absolute API root including /api/v1, for example on a local proxy. */
  baseUrl?: string;
}

export interface ActiveAlert {
  region: string;
  state: Exclude<AlertState, 'clear'>;
  since: string;
  last: string;
  stale: boolean;
  source: 'official' | 'relay';
  source_url?: string;
  by?: string[];
  missile_declared_at?: string;
  provisional?: boolean;
  provisional_reason?: string;
  [field: string]: unknown;
}

export interface Snapshot {
  updated: string;
  active: ActiveAlert[];
  count?: number;
  [field: string]: unknown;
}

/** Corrections may omit the target. Use newState for the resolved value. */
export interface ChangeRecord {
  region: string;
  at?: string;
  from?: AlertState;
  to?: AlertState;
  source?: 'official' | 'relay';
  ended?: string;
  alert_id?: string;
  n?: number;
  type?: string;
  [field: string]: unknown;
}

export interface Notice {
  type?: string;
  [field: string]: unknown;
}

export interface AlertListeners {
  state: (snapshot: Snapshot) => void;
  change: (region: string, oldState: AlertState | undefined, newState: AlertState, record: ChangeRecord) => void;
  status: (status: StreamStatus) => void;
  notice: (notice: Notice) => void;
  error: (error: Error) => void;
}

export type AlertEvent =
  | { type: 'state'; snapshot: Snapshot }
  | { type: 'change'; region: string; oldState: AlertState | undefined; newState: AlertState; record: ChangeRecord }
  | { type: 'status'; status: StreamStatus }
  | { type: 'notice'; notice: Notice }
  | { type: 'error'; error: Error };

export class AlertStream implements AsyncIterable<AlertEvent> {
  constructor(options?: AlertStreamOptions);
  /** Live map, updated in place. Treat it as read-only. */
  readonly state: Map<string, AlertState>;
  readonly status: StreamStatus;
  /** Returns undefined before data arrives or outside the region filter. */
  getState(region: string): AlertState | undefined;
  on<K extends keyof AlertListeners>(type: K, listener: AlertListeners[K]): this;
  off<K extends keyof AlertListeners>(type: K, listener: AlertListeners[K]): this;
  close(): void;
  /** Breaking out of a for-await loop closes this stream. */
  [Symbol.asyncIterator](): AsyncIterableIterator<AlertEvent>;
}

/** Receive current values on each snapshot and subsequent changes. */
export function watch(
  regions: string | readonly string[],
  listener: (region: string, state: AlertState) => void,
  options?: Omit<AlertStreamOptions, 'regions'>,
): AlertStream;
