/**
 * Nèrvi SRE watcher — Farga signal writer (N-7, #9).
 *
 * For every alert published to occitan.ops.sre.alerts, write one Farga signal so the
 * anomaly enters the stack's project memory. Properties:
 *  - BEST EFFORT: never throws; a Farga outage cannot affect alert publishing or the
 *    pod log stream (the sink calls this fire-and-forget).
 *  - DEDUP / THROTTLE: at most one signal per (namespace, pod, classification) per
 *    throttle window (default 15 minutes), so a crash-looping pod doesn't flood Farga.
 *    The window starts when a write is ATTEMPTED, so a failing Farga is not hammered.
 *    State is in memory and bounded (MAX_TRACKED_KEYS).
 *  - AUTH: `Authorization: Bearer <FARGA_AUTH_TOKEN>`. The token is the already-resolved
 *    farga_write secret mounted from a Kubernetes Secret; this component never talks to
 *    Gardian, and the token is never logged.
 *  - NO LOG EXCERPT in the signal (redaction decision): classification, severity, namespace,
 *    pod and timestamp only.
 *  - DISABLED unless both FARGA_URL and FARGA_AUTH_TOKEN are set.
 */
import { ALERT_SUBJECT, type Alert } from './core.js';

/** Alert → Farga signal seam used by ClassifyingSink. */
export interface AlertSignaler {
  signal(alert: Alert): Promise<void>;
}

export type FargaFetch = (url: string, init: RequestInit) => Promise<{ ok: boolean; status: number }>;

export const DEFAULT_THROTTLE_SECONDS = 900; // 15 minutes
export const DEFAULT_PROJECT = 'nervi';
export const SIGNAL_SOURCE = 'sre-watcher';
const MAX_TRACKED_KEYS = 1000;
const REQUEST_TIMEOUT_MS = 5_000;

export interface FargaSignalOptions {
  url: string;
  token: string;
  project?: string;
  throttleSeconds?: number;
  fetchImpl?: FargaFetch;
  now?: () => number;
  log?: (msg: string) => void;
}

export class FargaSignalWriter implements AlertSignaler {
  private readonly url: string;
  private readonly token: string;
  private readonly project: string;
  private readonly throttleMs: number;
  private readonly fetchImpl: FargaFetch;
  private readonly now: () => number;
  private readonly log: (msg: string) => void;
  /** key → time (ms) of the last attempted write. Insertion-ordered for cheap eviction. */
  private readonly lastAttempt = new Map<string, number>();

  constructor(opts: FargaSignalOptions) {
    this.url = opts.url.replace(/\/+$/, '');
    this.token = opts.token;
    this.project = opts.project || DEFAULT_PROJECT;
    this.throttleMs = (opts.throttleSeconds ?? DEFAULT_THROTTLE_SECONDS) * 1000;
    this.fetchImpl = opts.fetchImpl ?? ((u, i) => fetch(u, i));
    this.now = opts.now ?? Date.now;
    this.log = opts.log ?? (() => {});
  }

  /** Build from env; null (feature off) unless FARGA_URL and FARGA_AUTH_TOKEN are both set. */
  static fromEnv(env: NodeJS.ProcessEnv, log?: (msg: string) => void): FargaSignalWriter | null {
    const url = env.FARGA_URL;
    const token = env.FARGA_AUTH_TOKEN;
    if (!url || !token) return null;
    const parsed = Number(env.FARGA_SIGNAL_THROTTLE_SECONDS);
    const throttleSeconds = Number.isFinite(parsed) && parsed >= 0 && env.FARGA_SIGNAL_THROTTLE_SECONDS ? parsed : DEFAULT_THROTTLE_SECONDS;
    return new FargaSignalWriter({ url, token, project: env.FARGA_PROJECT, throttleSeconds, log });
  }

  config(): { project: string; throttleSeconds: number } {
    return { project: this.project, throttleSeconds: this.throttleMs / 1000 };
  }

  trackedKeys(): number {
    return this.lastAttempt.size;
  }

  async signal(alert: Alert): Promise<void> {
    const key = `${alert.namespace}/${alert.pod}|${alert.classification}`;
    const nowMs = this.now();
    const last = this.lastAttempt.get(key);
    if (last !== undefined && nowMs - last < this.throttleMs) return;
    this.remember(key, nowMs);

    // Deliberately NO log excerpt: log lines can carry sensitive data and must not reach
    // Farga's long-term memory. The full alert (with excerpt) stays on occitan.ops.sre.alerts;
    // the signal only points at it (subject + timestamp).
    const content =
      `[${alert.severity}] ${alert.classification} in ${alert.namespace}/${alert.pod} ` +
      `(source event: ${ALERT_SUBJECT} @ ${alert.timestamp})`;
    try {
      const res = await this.fetchImpl(`${this.url}/signals`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: `Bearer ${this.token}` },
        body: JSON.stringify({ project: this.project, signals: [{ project: this.project, content, source: SIGNAL_SOURCE }] }),
        signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
      });
      if (!res.ok) this.log(`farga signal not accepted (HTTP ${res.status})`);
    } catch (err) {
      // Error name / code only — never err.message (could embed request details).
      const e = err as { cause?: { code?: string }; name?: string };
      this.log(`farga signal failed (${e?.cause?.code ?? e?.name ?? 'error'})`);
    }
  }

  private remember(key: string, nowMs: number): void {
    this.lastAttempt.delete(key); // re-insert at the end (most recent)
    this.lastAttempt.set(key, nowMs);
    if (this.lastAttempt.size <= MAX_TRACKED_KEYS) return;
    // Sweep expired entries first, then drop the oldest until within the bound.
    for (const [k, t] of this.lastAttempt) {
      if (nowMs - t >= this.throttleMs) this.lastAttempt.delete(k);
    }
    for (const k of this.lastAttempt.keys()) {
      if (this.lastAttempt.size <= MAX_TRACKED_KEYS) break;
      this.lastAttempt.delete(k);
    }
  }
}
