import { describe, expect, it } from 'vitest';
import { ALERT_SUBJECT, type Alert, type AlertPublisher, type LogLine } from '../src/core.js';
import { FargaSignalWriter, type FargaFetch } from '../src/farga.js';
import { ClassifyingSink } from '../src/sinks.js';

const TOKEN = 'sekret-token-123';

const alert = (over: Partial<Alert> = {}): Alert => ({
  pod: 'api-7d', namespace: 'sre', severity: 'critical', classification: 'oom',
  excerpt: 'container OOMKilled', timestamp: '2026-07-06T00:00:00.000Z', ...over,
});

function harness(over: { throttleSeconds?: number; fetchImpl?: FargaFetch; project?: string } = {}) {
  const calls: Array<{ url: string; init: RequestInit }> = [];
  const logs: string[] = [];
  let t = 1_000_000;
  const fetchImpl: FargaFetch = over.fetchImpl ?? (async (url, init) => { calls.push({ url, init }); return { ok: true, status: 200 }; });
  const wrapped: FargaFetch = async (url, init) => { if (over.fetchImpl) calls.push({ url, init }); return fetchImpl(url, init); };
  const writer = new FargaSignalWriter({
    url: 'http://farga:7500/', token: TOKEN, project: over.project ?? 'nervi',
    throttleSeconds: over.throttleSeconds ?? 900,
    fetchImpl: over.fetchImpl ? wrapped : fetchImpl, now: () => t, log: (m) => logs.push(m),
  });
  return { writer, calls, logs, advance: (s: number) => { t += s * 1000; } };
}

describe('FargaSignalWriter', () => {
  it('writes one well-formed signal with bearer auth', async () => {
    const h = harness();
    await h.writer.signal(alert());
    expect(h.calls).toHaveLength(1);
    expect(h.calls[0].url).toBe('http://farga:7500/signals');
    expect((h.calls[0].init.headers as Record<string, string>).authorization).toBe(`Bearer ${TOKEN}`);
    const body = JSON.parse(h.calls[0].init.body as string);
    expect(body.project).toBe('nervi');
    expect(body.signals).toHaveLength(1);
    expect(body.signals[0]).toMatchObject({ project: 'nervi', source: 'sre-watcher' });
    const c: string = body.signals[0].content;
    for (const part of ['critical', 'oom', 'sre/api-7d', ALERT_SUBJECT, '2026-07-06T00:00:00.000Z']) {
      expect(c).toContain(part);
    }
  });

  it('dedups: one signal per pod+classification within the window', async () => {
    const h = harness({ throttleSeconds: 900 });
    await h.writer.signal(alert());
    await h.writer.signal(alert());
    h.advance(899);
    await h.writer.signal(alert());
    expect(h.calls).toHaveLength(1);
    h.advance(2); // now past 900s
    await h.writer.signal(alert());
    expect(h.calls).toHaveLength(2);
  });

  it('does not dedup across different pods or classifications', async () => {
    const h = harness();
    await h.writer.signal(alert());
    await h.writer.signal(alert({ pod: 'api-9z' }));
    await h.writer.signal(alert({ namespace: 'other' }));
    await h.writer.signal(alert({ classification: 'crash_loop' }));
    expect(h.calls).toHaveLength(4);
  });

  it('never sends any part of the log excerpt (redaction decision)', async () => {
    const h = harness();
    await h.writer.signal(alert({ excerpt: 'password=hunter2 container OOMKilled' }));
    const raw = h.calls[0].init.body as string;
    expect(raw).not.toContain('hunter2');
    expect(raw).not.toContain('password');
    expect(raw).not.toContain('container OOMKilled');
  });

  it('never throws and never leaks the token when Farga fails (HTTP error)', async () => {
    const h = harness({ fetchImpl: async () => ({ ok: false, status: 401 }) });
    await expect(h.writer.signal(alert())).resolves.toBeUndefined();
    expect(h.logs.join('\n')).toMatch(/401/);
    expect(h.logs.join('\n')).not.toContain(TOKEN);
  });

  it('never throws and never leaks the token when the request errors', async () => {
    const h = harness({ fetchImpl: async () => { const e = new TypeError(`fetch failed Bearer ${TOKEN}`); (e as { cause?: unknown }).cause = { code: 'ECONNREFUSED' }; throw e; } });
    await expect(h.writer.signal(alert())).resolves.toBeUndefined();
    expect(h.logs.join('\n')).toMatch(/ECONNREFUSED/);
    expect(h.logs.join('\n')).not.toContain(TOKEN);
  });

  it('does not retry a failed write inside the window (no request storm while Farga is down)', async () => {
    const h = harness({ fetchImpl: async () => ({ ok: false, status: 503 }) });
    await h.writer.signal(alert());
    await h.writer.signal(alert());
    expect(h.calls).toHaveLength(1);
  });

  it('keeps its dedup memory bounded', async () => {
    const h = harness({ throttleSeconds: 3600 });
    for (let i = 0; i < 5000; i++) await h.writer.signal(alert({ pod: `p-${i}` }));
    expect(h.writer.trackedKeys()).toBeLessThanOrEqual(1000);
  });
});

describe('FargaSignalWriter.fromEnv', () => {
  it('is disabled (null) unless both FARGA_URL and FARGA_AUTH_TOKEN are set', () => {
    expect(FargaSignalWriter.fromEnv({})).toBeNull();
    expect(FargaSignalWriter.fromEnv({ FARGA_URL: 'http://f' })).toBeNull();
    expect(FargaSignalWriter.fromEnv({ FARGA_AUTH_TOKEN: 't' })).toBeNull();
    expect(FargaSignalWriter.fromEnv({ FARGA_URL: '', FARGA_AUTH_TOKEN: 't' })).toBeNull();
    expect(FargaSignalWriter.fromEnv({ FARGA_URL: 'http://f', FARGA_AUTH_TOKEN: 't' })).not.toBeNull();
  });
  it('defaults: project nervi, 15-minute throttle', () => {
    const w = FargaSignalWriter.fromEnv({ FARGA_URL: 'http://f', FARGA_AUTH_TOKEN: 't' })!;
    expect(w.config()).toMatchObject({ project: 'nervi', throttleSeconds: 900 });
  });
  it('rejects a nonsensical throttle and falls back to the default', () => {
    const w = FargaSignalWriter.fromEnv({ FARGA_URL: 'http://f', FARGA_AUTH_TOKEN: 't', FARGA_SIGNAL_THROTTLE_SECONDS: 'abc' })!;
    expect(w.config().throttleSeconds).toBe(900);
  });
});

describe('ClassifyingSink + Farga signal', () => {
  const line = (message: string): LogLine => ({ namespace: 'sre', pod: 'api-7d', container: 'app', message, timestamp: '2026-07-06T00:00:00.000Z' });
  const okPublisher = (calls: string[]): AlertPublisher => ({ publish: async (_s, p) => { calls.push(p); } });

  it('a simulated alert produces exactly one NATS alert and exactly one Farga signal', async () => {
    const h = harness();
    const published: string[] = [];
    const sink = new ClassifyingSink(okPublisher(published), undefined, h.writer);
    await sink.emit(line('container OOMKilled'));
    await sink.flush();
    expect(published).toHaveLength(1);
    expect(h.calls).toHaveLength(1);
  });

  it('repeated alerts for the same pod+reason write one signal', async () => {
    const h = harness();
    const sink = new ClassifyingSink(okPublisher([]), undefined, h.writer);
    for (let i = 0; i < 5; i++) await sink.emit(line('container OOMKilled'));
    await sink.flush();
    expect(h.calls).toHaveLength(1);
  });

  it('non-matching lines write nothing', async () => {
    const h = harness();
    const sink = new ClassifyingSink(okPublisher([]), undefined, h.writer);
    await sink.emit(line('all good'));
    await sink.flush();
    expect(h.calls).toHaveLength(0);
  });

  it('no signal when the NATS publish failed (a signal only follows a published alert)', async () => {
    const h = harness();
    const failing: AlertPublisher = { publish: async () => { throw new Error('nats down'); } };
    const sink = new ClassifyingSink(failing, undefined, h.writer);
    await sink.emit(line('container OOMKilled'));
    await sink.flush();
    expect(h.calls).toHaveLength(0);
  });

  it('a hanging Farga does not block emit (signal is fire-and-forget)', async () => {
    const h = harness({ fetchImpl: () => new Promise(() => {}) });
    const sink = new ClassifyingSink(okPublisher([]), undefined, h.writer);
    await expect(sink.emit(line('container OOMKilled'))).resolves.toBeUndefined();
  });
});
