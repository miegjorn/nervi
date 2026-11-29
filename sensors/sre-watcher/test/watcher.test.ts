import { describe, expect, it } from 'vitest';
import {
  podKey,
  type LogLine,
  type PodRef,
  type PodSource,
  type RawLogLine,
  type StreamLogsOptions,
  type WatchConfig,
} from '../src/core.js';
import { LogWatcher } from '../src/watcher.js';

const CONFIG: WatchConfig = {
  namespaces: ['sre'],
  sinceSeconds: 10,
  pollIntervalMs: 1,
  reconnectBackoffMs: 1,
  maxReconnectBackoffMs: 4,
  stableStreamMs: 30_000,
};

/** A sleep that always yields to the event loop and never blocks on real time. */
const fastSleep = (_ms: number, signal: AbortSignal): Promise<void> =>
  new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const t = setTimeout(resolve, 0);
    signal.addEventListener('abort', () => { clearTimeout(t); resolve(); }, { once: true });
  });

/**
 * Scriptable PodSource. `targetScript` supplies successive listTargets results
 * (the last entry repeats). `episodes` maps a podKey to a queue of log batches;
 * each batch is yielded then the stream ends — modelling a follow stream that
 * closed and must be reconnected.
 */
class FakePodSource implements PodSource {
  targetScript: PodRef[][];
  episodes = new Map<string, RawLogLine[][]>();
  streamCalls: Array<{ ref: PodRef; opts: StreamLogsOptions }> = [];
  /** Called with the 0-based stream index when a stream starts (e.g. to advance a fake clock). */
  onStream?: (index: number) => void;

  constructor(targets: PodRef[][]) {
    this.targetScript = targets;
  }

  async listTargets(): Promise<PodRef[]> {
    return this.targetScript.length > 1 ? this.targetScript.shift()! : this.targetScript[0] ?? [];
  }

  async *streamLogs(ref: PodRef, opts: StreamLogsOptions): AsyncIterable<RawLogLine> {
    this.onStream?.(this.streamCalls.length);
    this.streamCalls.push({ ref, opts: { ...opts } });
    const batch = this.episodes.get(podKey(ref))?.shift();
    if (batch) {
      for (const line of batch) {
        if (opts.signal.aborted) return;
        yield line;
      }
    }
    // batch (or absence of one) exhausted → generator returns → stream "ended".
  }
}

class RecordingSink {
  lines: LogLine[] = [];
  constructor(private readonly onEmit?: (line: LogLine) => void) {}
  emit(line: LogLine): void {
    this.lines.push(line);
    this.onEmit?.(line);
  }
}

const POD: PodRef = { namespace: 'sre', pod: 'api-7d', container: 'app' };

describe('LogWatcher.streamPod', () => {
  it('emits each streamed line enriched with pod identity and timestamp', async () => {
    const source = new FakePodSource([[POD]]);
    source.episodes.set(podKey(POD), [
      [
        { timestamp: 't1', message: 'hello' },
        { timestamp: 't2', message: 'world' },
      ],
    ]);
    const controller = new AbortController();
    const sink = new RecordingSink((l) => {
      if (l.message === 'world') controller.abort();
    });

    const watcher = new LogWatcher({ source, sink, config: CONFIG, sleep: fastSleep });
    await watcher.streamPod(POD, controller.signal);

    expect(sink.lines).toEqual([
      { namespace: 'sre', pod: 'api-7d', container: 'app', message: 'hello', timestamp: 't1' },
      { namespace: 'sre', pod: 'api-7d', container: 'app', message: 'world', timestamp: 't2' },
    ]);
  });

  it('never emits a line without a timestamp (the log API error text) and warns once per connection', async () => {
    const source = new FakePodSource([[POD]]);
    source.episodes.set(podKey(POD), [
      [
        { timestamp: '', message: 'failed to create fsnotify watcher: too many open files' },
        { timestamp: '', message: 'another non-log line' },
      ],
    ]);
    const controller = new AbortController();
    const sink = new RecordingSink();
    const warns: Array<{ msg: string; meta?: Record<string, unknown> }> = [];
    const logger = { info() {}, error() {}, warn: (msg: string, meta?: Record<string, unknown>) => warns.push({ msg, meta }) };

    const watcher = new LogWatcher({
      source,
      sink,
      config: CONFIG,
      logger,
      sleep: async () => controller.abort(), // stop after the first connection
    });
    await watcher.streamPod(POD, controller.signal);

    expect(sink.lines).toHaveLength(0); // never fed to the classifier
    const nonLog = warns.filter((w) => w.msg === 'log stream returned non-log text');
    expect(nonLog).toHaveLength(1); // once per connection, not once per line
    expect(String(nonLog[0].meta?.text)).toContain('fsnotify');
  });

  it('backs off exponentially to the max when streams end immediately, even if they return non-log text', async () => {
    const source = new FakePodSource([[POD]]);
    const err = { timestamp: '', message: 'failed to create fsnotify watcher: too many open files' };
    source.episodes.set(podKey(POD), Array.from({ length: 7 }, () => [err]));
    const controller = new AbortController();
    const sleeps: number[] = [];
    const watcher = new LogWatcher({
      source,
      sink: new RecordingSink(),
      config: { ...CONFIG, reconnectBackoffMs: 1000, maxReconnectBackoffMs: 8000 },
      sleep: async (ms) => {
        sleeps.push(ms);
        if (sleeps.length >= 7) controller.abort();
      },
    });
    await watcher.streamPod(POD, controller.signal);
    expect(sleeps).toEqual([1000, 2000, 4000, 8000, 8000, 8000, 8000]);
  });

  it('does not reset the backoff just because log lines arrived on a short-lived stream', async () => {
    const source = new FakePodSource([[POD]]);
    // every connection returns one real, newer timestamped line and then closes at once
    source.episodes.set(
      podKey(POD),
      Array.from({ length: 5 }, (_, i) => [{ timestamp: `2026-01-01T00:00:0${i}.000000000Z`, message: `line ${i}` }]),
    );
    const controller = new AbortController();
    const sleeps: number[] = [];
    const watcher = new LogWatcher({
      source,
      sink: new RecordingSink(),
      config: { ...CONFIG, reconnectBackoffMs: 1000, maxReconnectBackoffMs: 8000 },
      sleep: async (ms) => {
        sleeps.push(ms);
        if (sleeps.length >= 5) controller.abort();
      },
    });
    await watcher.streamPod(POD, controller.signal);
    expect(sleeps).toEqual([1000, 2000, 4000, 8000, 8000]);
  });

  it('resets the backoff to the base only after a stream has stayed open for the stable threshold', async () => {
    let t = 0;
    const source = new FakePodSource([[POD]]);
    const lived = [0, 0, 60_000, 0, 0]; // how long (fake ms) each connection stays open
    source.onStream = (i) => {
      t += lived[i] ?? 0;
    };
    const controller = new AbortController();
    const sleeps: number[] = [];
    const watcher = new LogWatcher({
      source,
      sink: new RecordingSink(),
      config: { ...CONFIG, reconnectBackoffMs: 1000, maxReconnectBackoffMs: 8000, stableStreamMs: 30_000 },
      clock: () => t,
      sleep: async (ms) => {
        sleeps.push(ms);
        if (sleeps.length >= 5) controller.abort();
      },
    });
    await watcher.streamPod(POD, controller.signal);
    // two instant failures (1000, 2000), then a 60 s stream -> reset to base (1000), then it grows again
    expect(sleeps).toEqual([1000, 2000, 1000, 2000, 4000]);
  });

  it('resumes after a dropped stream using sinceTime and dedups the boundary line', async () => {
    const source = new FakePodSource([[POD]]);
    source.episodes.set(podKey(POD), [
      // first attach: two lines, then the follow stream drops
      [
        { timestamp: 't1', message: 'a' },
        { timestamp: 't2', message: 'b' },
      ],
      // reconnect redelivers the boundary line t2 then a fresh line t3
      [
        { timestamp: 't2', message: 'b' },
        { timestamp: 't3', message: 'c' },
      ],
    ]);
    const controller = new AbortController();
    const sink = new RecordingSink((l) => {
      if (l.message === 'c') controller.abort();
    });

    const watcher = new LogWatcher({ source, sink, config: CONFIG, sleep: fastSleep });
    await watcher.streamPod(POD, controller.signal);

    // b appears exactly once — the redelivered boundary copy is dropped.
    expect(sink.lines.map((l) => l.message)).toEqual(['a', 'b', 'c']);
    // first attach has no cursor; the reconnect resumes from the last timestamp.
    expect(source.streamCalls[0].opts.sinceTime).toBeUndefined();
    expect(source.streamCalls[0].opts.sinceSeconds).toBe(10);
    expect(source.streamCalls[1].opts.sinceTime).toBe('t2');
  });
});

describe('LogWatcher.reconcile', () => {
  it('starts tracking newly-seen pods', async () => {
    const source = new FakePodSource([[POD]]);
    const sink = new RecordingSink();
    const parent = new AbortController();

    const watcher = new LogWatcher({ source, sink, config: CONFIG, sleep: fastSleep });
    await watcher.reconcile(parent.signal);

    expect([...watcher.trackedKeys()]).toEqual([podKey(POD)]);

    parent.abort();
    await watcher.drain();
  });

  it('drops a rotated-away pod and picks up its replacement', async () => {
    const oldPod: PodRef = { namespace: 'sre', pod: 'api-OLD', container: 'app' };
    const newPod: PodRef = { namespace: 'sre', pod: 'api-NEW', container: 'app' };
    // first list returns the old pod, every subsequent list returns the new one.
    const source = new FakePodSource([[oldPod], [newPod]]);
    const sink = new RecordingSink();
    const parent = new AbortController();

    const watcher = new LogWatcher({ source, sink, config: CONFIG, sleep: fastSleep });

    await watcher.reconcile(parent.signal);
    expect([...watcher.trackedKeys()]).toEqual([podKey(oldPod)]);

    await watcher.reconcile(parent.signal);
    expect([...watcher.trackedKeys()]).toEqual([podKey(newPod)]);

    parent.abort();
    await watcher.drain();
  });
});
