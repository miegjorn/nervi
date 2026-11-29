/**
 * N-4 integration test — SRE sensor → occitan.ops.sre.alerts → consumer.
 *
 * Runs against a real NATS server with JetStream enabled. The NATS URL is
 * read from the NATS_URL env var (default: nats://localhost:4222).
 *
 * The test provisions the OCCITAN stream, runs the full publish→subscribe
 * chain, and verifies:
 *   - payload integrity (round-trip byte-for-byte)
 *   - qualifier integrity (Nervi-Qualifier header survives round-trip)
 *   - durability (consumer created AFTER publish still receives messages)
 *   - ack semantics (acked messages not redelivered to same durable consumer)
 *   - independent cursor (fresh consumer name replays from stream beginning)
 *   - subject filtering (messages on different ops.* subjects not delivered)
 *   - subject validation (non-occitan.* subject rejected before touching the bus)
 *
 * CI spins up `nats:2.10-alpine -js` as a service; locally you can run:
 *   docker run --rm -p 4222:4222 nats:2.10-alpine -js
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { connect, type JetStreamManager, type NatsConnection, AckPolicy, RetentionPolicy } from 'nats';
import { NatsBus } from '../src/bus.js';
import { STREAM_NAME, STREAM_SUBJECTS, SubjectBindingError, ValidationError } from '../src/core.js';

// ---------------------------------------------------------------------------
// Stream provisioning helpers
// ---------------------------------------------------------------------------

const NATS_URL = process.env.NATS_URL ?? 'nats://localhost:4222';

/** Provision the OCCITAN stream — idempotent, purges on each test run. */
async function ensureStream(jsm: JetStreamManager): Promise<void> {
  try {
    await jsm.streams.info(STREAM_NAME);
    // Stream exists — purge so each test run starts from seq 1.
    await jsm.streams.purge(STREAM_NAME);
  } catch {
    // Stream absent — create it.
    await jsm.streams.add({
      name: STREAM_NAME,
      subjects: STREAM_SUBJECTS,
      retention: RetentionPolicy.Limits,
    });
  }
}

/** Delete a durable consumer (best-effort, ignore if absent). */
async function deleteConsumer(jsm: JetStreamManager, name: string): Promise<void> {
  try {
    await jsm.consumers.delete(STREAM_NAME, name);
  } catch {
    // Absent — that is fine.
  }
}

// ---------------------------------------------------------------------------
// Test suite
// ---------------------------------------------------------------------------

describe('N-4 integration: SRE sensor → occitan.ops.sre.alerts → consumer', () => {
  let nc: NatsConnection;
  let jsm: JetStreamManager;
  let bus: NatsBus;

  const CONSUMER_A = 'sre-test-consumer-a';
  const CONSUMER_B = 'sre-test-consumer-b';

  const ALERT_1 = JSON.stringify({ level: 'critical', node: 'node-3', msg: 'disk 95% full' });
  const ALERT_2 = JSON.stringify({ level: 'warning', node: 'node-7', msg: 'cpu spike detected' });

  beforeAll(async () => {
    nc = await connect({ servers: NATS_URL, name: 'nervi-n4-test' });
    jsm = await nc.jetstreamManager();
    await ensureStream(jsm);
    // Delete any leftover durable consumers from a previous run.
    await deleteConsumer(jsm, CONSUMER_A);
    await deleteConsumer(jsm, CONSUMER_B);
    bus = await NatsBus.connect(NATS_URL);
  });

  afterAll(async () => {
    await deleteConsumer(jsm, CONSUMER_A);
    await deleteConsumer(jsm, CONSUMER_B);
    await bus.close();
    await nc.drain();
  });

  // -------------------------------------------------------------------------
  // Step 1-2: publish two alerts (producer side).
  // The consumer has NOT been created yet — proving durable delivery.
  // -------------------------------------------------------------------------

  it('publishes first alert (info) with payload and qualifier', async () => {
    const result = await bus.publish('occitan.ops.sre.alerts', ALERT_1, 'info');
    expect(result.stream).toBe(STREAM_NAME);
    expect(typeof result.seq).toBe('number');
    expect(result.seq).toBeGreaterThanOrEqual(1);
  });

  it('publishes second alert (cross-project) and seq increments', async () => {
    const first = await bus.publish('occitan.ops.sre.alerts', ALERT_1, 'info');
    const second = await bus.publish('occitan.ops.sre.alerts', ALERT_2, 'cross-project');
    expect(second.seq).toBeGreaterThan(first.seq);
  });

  // -------------------------------------------------------------------------
  // Reset: purge & republish exactly two known messages so later assertions
  // have a deterministic baseline.
  // Note: NATS stream purge removes messages but does NOT reset the sequence
  // counter — we assert relative ordering, not absolute sequence numbers.
  // -------------------------------------------------------------------------

  it('baseline: purge stream and publish exactly the two test alerts', async () => {
    await jsm.streams.purge(STREAM_NAME);
    const r1 = await bus.publish('occitan.ops.sre.alerts', ALERT_1, 'info');
    const r2 = await bus.publish('occitan.ops.sre.alerts', ALERT_2, 'cross-project');
    expect(r1.seq).toBeGreaterThanOrEqual(1);
    expect(r2.seq).toBeGreaterThan(r1.seq);
  });

  // -------------------------------------------------------------------------
  // Step 3-5: consumer created AFTER publication — durable delivery.
  // -------------------------------------------------------------------------

  it('consumer created after publication receives both alerts (durability)', async () => {
    // The consumer does not exist yet — NatsBus.fetch() creates it lazily.
    const messages = await bus.fetch('occitan.ops.sre.alerts', CONSUMER_A, 10);
    expect(messages).toHaveLength(2);
  });

  it('payload round-trips byte-for-byte', async () => {
    // Purge and republish, then use a fresh consumer name to replay.
    await jsm.streams.purge(STREAM_NAME);
    await bus.publish('occitan.ops.sre.alerts', ALERT_1, 'info');
    await bus.publish('occitan.ops.sre.alerts', ALERT_2, 'cross-project');

    const messages = await bus.fetch('occitan.ops.sre.alerts', CONSUMER_B, 10);
    expect(messages[0].payload).toBe(ALERT_1);
    expect(messages[1].payload).toBe(ALERT_2);
  });

  it('qualifier header survives the round-trip', async () => {
    // CONSUMER_B already acked both messages (previous test).
    // Repopulate and use a new cursor.
    await jsm.streams.purge(STREAM_NAME);
    await deleteConsumer(jsm, CONSUMER_B);
    await bus.publish('occitan.ops.sre.alerts', ALERT_1, 'info');
    await bus.publish('occitan.ops.sre.alerts', ALERT_2, 'cross-project');

    const messages = await bus.fetch('occitan.ops.sre.alerts', CONSUMER_B, 10);
    expect(messages[0].qualifier).toBe('info');
    expect(messages[1].qualifier).toBe('cross-project');
  });

  it('sequence numbers are ascending', async () => {
    await jsm.streams.purge(STREAM_NAME);
    await deleteConsumer(jsm, CONSUMER_A);
    await bus.publish('occitan.ops.sre.alerts', ALERT_1, 'info');
    await bus.publish('occitan.ops.sre.alerts', ALERT_2, 'cross-project');

    const messages = await bus.fetch('occitan.ops.sre.alerts', CONSUMER_A, 10);
    expect(messages[0].sequence).toBeLessThan(messages[1].sequence);
  });

  it('timestamp is present and ISO-8601', async () => {
    await jsm.streams.purge(STREAM_NAME);
    await deleteConsumer(jsm, CONSUMER_A);
    await bus.publish('occitan.ops.sre.alerts', ALERT_1, 'info');

    const [msg] = await bus.fetch('occitan.ops.sre.alerts', CONSUMER_A, 1);
    expect(msg.timestamp).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}/);
    expect(() => new Date(msg.timestamp)).not.toThrow();
    expect(new Date(msg.timestamp).getTime()).not.toBeNaN();
  });

  // -------------------------------------------------------------------------
  // Step 6: ack semantics — same durable consumer gets 0 messages on repeat.
  // -------------------------------------------------------------------------

  it('acked messages are not redelivered to the same durable consumer', async () => {
    // CONSUMER_A already acked all messages in the previous tests.
    // Ensure stream has messages but CONSUMER_A's cursor is past them.
    await jsm.streams.purge(STREAM_NAME);
    await deleteConsumer(jsm, CONSUMER_A);
    await bus.publish('occitan.ops.sre.alerts', ALERT_1, 'info');
    await bus.publish('occitan.ops.sre.alerts', ALERT_2, 'cross-project');

    // First fetch — consumes and acks both.
    const first = await bus.fetch('occitan.ops.sre.alerts', CONSUMER_A, 10);
    expect(first).toHaveLength(2);

    // Second fetch — cursor advanced, nothing pending.
    const second = await bus.fetch('occitan.ops.sre.alerts', CONSUMER_A, 10);
    expect(second).toHaveLength(0);
  });

  // -------------------------------------------------------------------------
  // Step 7: independent cursor — fresh consumer name replays from beginning.
  // -------------------------------------------------------------------------

  it('a fresh consumer name replays all messages from the stream', async () => {
    // The stream still holds the two alerts from the previous test.
    // CONSUMER_B has a cursor from an earlier test but we deleted and
    // re-created it, so let's use a truly new name.
    const CURSOR_NEW = 'sre-test-cursor-fresh';
    await deleteConsumer(jsm, CURSOR_NEW);

    try {
      const messages = await bus.fetch('occitan.ops.sre.alerts', CURSOR_NEW, 10);
      expect(messages).toHaveLength(2);
    } finally {
      await deleteConsumer(jsm, CURSOR_NEW);
    }
  });

  // -------------------------------------------------------------------------
  // Subject filtering: a message on ops.other is NOT delivered to
  // ops.sre.alerts consumer.
  // -------------------------------------------------------------------------

  it('messages on a different occitan.* subject are not delivered to the occitan.ops.sre.alerts consumer', async () => {
    await jsm.streams.purge(STREAM_NAME);
    await deleteConsumer(jsm, CONSUMER_A);

    // Publish to a different subject (still in OCCITAN stream via occitan.>).
    await bus.publish('occitan.ops.infra.metrics', '{"cpu":0.75}', 'data');

    // Consumer filtered to ops.sre.alerts should receive 0 messages.
    const messages = await bus.fetch('occitan.ops.sre.alerts', CONSUMER_A, 10);
    expect(messages).toHaveLength(0);
  });

  // -------------------------------------------------------------------------
  // Negative / edge: non-ops.* subject rejected before touching the bus.
  // -------------------------------------------------------------------------

  it('rejects a non-occitan.* subject at the validation layer', async () => {
    // assertSubject is called inside handlePublish/handleSubscribe — but we
    // can also verify it at the bus level by checking that ValidationError is
    // thrown when the handlers are involved. Here we test the core guard
    // directly via the handlers to stay integration-clean.
    const { handlePublish } = await import('../src/handlers.js');
    await expect(
      handlePublish(bus, { subject: 'dev.sre.alerts', payload: ALERT_1, qualifier: 'info' }),
    ).rejects.toThrow(ValidationError);
    // ops.* subjects are also rejected now that the stream captures occitan.> only
    await expect(
      handlePublish(bus, { subject: 'ops.sre.alerts', payload: ALERT_1, qualifier: 'info' }),
    ).rejects.toThrow(ValidationError);
  });

  // -------------------------------------------------------------------------
  // Durable consumer / subject binding: reusing a consumer name for a second
  // subject must be rejected, not silently served from the original subject.
  // -------------------------------------------------------------------------

  it('rejects reusing a durable consumer name for a different subject', async () => {
    const CONSUMER_BOUND = 'binding-test-consumer';
    await deleteConsumer(jsm, CONSUMER_BOUND);
    await jsm.streams.purge(STREAM_NAME);

    try {
      // First use binds the consumer to occitan.ops.sre.alerts.
      await bus.publish('occitan.ops.sre.alerts', ALERT_1, 'info');
      const first = await bus.fetch('occitan.ops.sre.alerts', CONSUMER_BOUND, 10);
      expect(first).toHaveLength(1);

      // Publish to a different subject and try to fetch it under the SAME
      // consumer name. Without the guard, NATS would silently deliver from the
      // original filter subject (or nothing); the guard turns it into an error.
      await bus.publish('occitan.review-request.guilhem', ALERT_2, 'info');
      await expect(
        bus.fetch('occitan.review-request.guilhem', CONSUMER_BOUND, 10),
      ).rejects.toBeInstanceOf(SubjectBindingError);

      // The error names both the bound and requested subjects.
      await bus.fetch('occitan.review-request.guilhem', CONSUMER_BOUND, 10).catch((err) => {
        expect(err.message).toContain('occitan.ops.sre.alerts');
        expect(err.message).toContain('occitan.review-request.guilhem');
      });
    } finally {
      await deleteConsumer(jsm, CONSUMER_BOUND);
    }
  });

  it('allows the same subject under its own consumer name (no false positive)', async () => {
    const CONSUMER_OK = 'binding-test-ok';
    await deleteConsumer(jsm, CONSUMER_OK);
    await jsm.streams.purge(STREAM_NAME);

    try {
      await bus.publish('occitan.review-request.guilhem', ALERT_1, 'info');
      // Two fetches on the matching subject both succeed — the guard does not
      // fire when the binding is consistent.
      const a = await bus.fetch('occitan.review-request.guilhem', CONSUMER_OK, 10);
      expect(a).toHaveLength(1);
      const b = await bus.fetch('occitan.review-request.guilhem', CONSUMER_OK, 10);
      expect(b).toHaveLength(0);
    } finally {
      await deleteConsumer(jsm, CONSUMER_OK);
    }
  });

  // -------------------------------------------------------------------------
  // max_messages respects pending count — no hang beyond fetch expiry.
  // -------------------------------------------------------------------------

  it('max_messages larger than pending count returns only what is pending', async () => {
    await jsm.streams.purge(STREAM_NAME);
    await deleteConsumer(jsm, CONSUMER_A);
    await bus.publish('occitan.ops.sre.alerts', ALERT_1, 'info');

    const messages = await bus.fetch('occitan.ops.sre.alerts', CONSUMER_A, 100);
    // Only 1 message was published; we asked for 100.
    expect(messages).toHaveLength(1);
  });
});

// ---------------------------------------------------------------------------
// #21: dispatch delivery lag
// ---------------------------------------------------------------------------

describe('#21 integration: consumerLag on occitan.dispatch.<component>', () => {
  const SUBJECT = 'occitan.dispatch.lagtest';
  const CONSUMER = 'lagtest-dispatch';
  let nc: NatsConnection;
  let jsm: JetStreamManager;
  let bus: NatsBus;

  beforeAll(async () => {
    nc = await connect({ servers: NATS_URL, name: 'nervi-lag-test' });
    jsm = await nc.jetstreamManager();
    await ensureStream(jsm);
    await deleteConsumer(jsm, CONSUMER);
    bus = await NatsBus.connect(NATS_URL);
  });

  afterAll(async () => {
    await deleteConsumer(jsm, CONSUMER);
    await bus.close();
    await nc.drain();
  });

  it('reports no consumers before one exists', async () => {
    expect(await bus.consumerLag(SUBJECT)).toEqual([]);
  });

  it('reports pending, then ack-cleared lag with ISO timestamps', async () => {
    await bus.publish(SUBJECT, 'one', 'info');
    await bus.publish(SUBJECT, 'two', 'info');
    await jsm.consumers.add(STREAM_NAME, { durable_name: CONSUMER, ack_policy: AckPolicy.Explicit, filter_subject: SUBJECT });

    const before = (await bus.consumerLag(SUBJECT)).find((c) => c.consumer === CONSUMER)!;
    expect(before.num_pending).toBe(2);
    expect(before.num_ack_pending).toBe(0);
    expect(before.last_acked).toBeNull();

    const got = await bus.fetch(SUBJECT, CONSUMER, 10); // fetch acks
    expect(got).toHaveLength(2);
    await new Promise((r) => setTimeout(r, 200));

    const after = (await bus.consumerLag(SUBJECT)).find((c) => c.consumer === CONSUMER)!;
    expect(after.num_pending).toBe(0);
    expect(after.num_ack_pending).toBe(0);
    expect(after.last_delivered).toMatch(/^\d{4}-\d{2}-\d{2}T/);
    expect(after.last_acked).toMatch(/^\d{4}-\d{2}-\d{2}T/);
    expect(Math.abs(Date.now() - Date.parse(after.last_acked!))).toBeLessThan(60_000);
  });
});

describe('subscribe exposes Nats-Msg-Id as msg_id', () => {
  const SUBJECT = 'occitan.dispatch.msgidtest';
  const CONSUMER = 'msgidtest-dispatch';
  let nc: NatsConnection;
  let jsm: JetStreamManager;
  let bus: NatsBus;

  beforeAll(async () => {
    nc = await connect({ servers: NATS_URL, name: 'nervi-msgid-test' });
    jsm = await nc.jetstreamManager();
    await ensureStream(jsm);
    await deleteConsumer(jsm, CONSUMER);
    bus = await NatsBus.connect(NATS_URL);
  });

  afterAll(async () => {
    await deleteConsumer(jsm, CONSUMER);
    await bus.close();
    await nc.drain();
  });

  it('returns the publisher msg_id, or null when none was set', async () => {
    await bus.publish(SUBJECT, 'with-id', 'info', 'dispatch-msgidtest-1-20261128');
    await bus.publish(SUBJECT, 'no-id', 'info');
    const got = await bus.fetch(SUBJECT, CONSUMER, 10);
    expect(got.map((m) => [m.payload, m.msg_id])).toEqual([
      ['with-id', 'dispatch-msgidtest-1-20261128'],
      ['no-id', null],
    ]);
  });
});

// ---------------------------------------------------------------------------
// #50: nervi-mcp must survive starting before NATS is up
// ---------------------------------------------------------------------------

describe('#50 integration: connect before NATS is available', () => {
  it('does not throw while NATS is unreachable, and works once it becomes reachable', async () => {
    // No extra binary needed: put a TCP forwarder in front of the real broker (NATS_URL) and
    // only start listening AFTER the client began connecting, so its first attempts get
    // ECONNREFUSED — exactly what a pod starting before NATS sees.
    const { createServer, connect: tcpConnect } = await import('node:net');
    const target = new URL(NATS_URL.replace(/^nats:/, 'tcp:'));
    const targetPort = Number(target.port || 4222);
    const targetHost = target.hostname;

    const probe = createServer();
    await new Promise<void>((r) => probe.listen(0, '127.0.0.1', r));
    const port = (probe.address() as { port: number }).port;
    await new Promise<void>((r) => probe.close(() => r())); // free the port: nothing listens now

    const url = `nats://127.0.0.1:${port}`;
    const connecting = NatsBus.connect(url).then((b) => ({ b }), (e: unknown) => ({ e }));
    await new Promise((r) => setTimeout(r, 2500)); // client is retrying against a closed port

    const sockets = new Set<import('node:net').Socket>();
    const proxy = createServer((client) => {
      const upstream = tcpConnect(targetPort, targetHost);
      sockets.add(client).add(upstream);
      client.pipe(upstream).pipe(client);
      const end = () => { client.destroy(); upstream.destroy(); };
      client.on('error', end); upstream.on('error', end);
    });
    await new Promise<void>((r) => proxy.listen(port, '127.0.0.1', r));
    try {
      const outcome = await Promise.race([
        connecting,
        new Promise<{ timeout: true }>((r) => setTimeout(() => r({ timeout: true }), 20_000)),
      ]);
      expect('e' in outcome ? String((outcome as { e: unknown }).e) : '').toBe('');
      expect('timeout' in outcome).toBe(false);
      const bus = (outcome as { b: NatsBus }).b;

      const nc = await connect({ servers: NATS_URL });
      await ensureStream(await nc.jetstreamManager());
      const res = await bus.publish('occitan.ops.boot-test', 'hello', 'info');
      expect(res.stream).toBe(STREAM_NAME);
      expect(bus.isHealthy()).toBe(true);
      await nc.drain();
      await bus.close();
    } finally {
      for (const s of sockets) s.destroy();
      await new Promise<void>((r) => proxy.close(() => r()));
    }
  }, 60_000);
});

// ---------------------------------------------------------------------------
// #63: nervi_dispatch_history — read-only, must not disturb durable consumers
// ---------------------------------------------------------------------------

describe('#63 integration: NatsBus.history is read-only', () => {
  const SUBJECT = 'occitan.dispatch.histtest';
  const AGENT = 'histtest-agent'; // a component agent's own durable consumer
  const BOUNDS = { maxPayloadBytes: 2000 };
  // The broker silently drops a repeated Nats-Msg-Id inside its duplicate window (even after a purge), so
  // every test uses ids that cannot collide with another test or a previous run.
  const RUN = Math.random().toString(36).slice(2, 8);
  const id = (tag: string, n: number | string) => `dispatch-histtest-${RUN}-${tag}-${n}`;
  let nc: NatsConnection;
  let jsm: JetStreamManager;
  let bus: NatsBus;

  const consumerState = async (name: string) => {
    const i = await jsm.consumers.info(STREAM_NAME, name);
    return {
      ack_floor: i.ack_floor.stream_seq,
      delivered: i.delivered.stream_seq,
      num_pending: i.num_pending,
      num_ack_pending: i.num_ack_pending,
      num_redelivered: i.num_redelivered,
    };
  };
  const consumerNames = async () => {
    const names: string[] = [];
    for await (const c of jsm.consumers.list(STREAM_NAME)) names.push(c.name);
    return names.sort();
  };

  beforeAll(async () => {
    nc = await connect({ servers: NATS_URL, name: 'nervi-history-test' });
    jsm = await nc.jetstreamManager();
    await ensureStream(jsm);
    await deleteConsumer(jsm, AGENT);
    bus = await NatsBus.connect(NATS_URL);
  });

  afterAll(async () => {
    await deleteConsumer(jsm, AGENT);
    await bus.close();
    await nc.drain();
  });

  it('lists dispatches oldest-first with msg_id, sequence and publish time; absent msg_id is null', async () => {
    await jsm.streams.purge(STREAM_NAME);
    const seqs: number[] = [];
    for (let i = 1; i <= 4; i++) seqs.push((await bus.publish(SUBJECT, `{"task":"t${i}"}`, 'info', id('list', i))).seq);
    seqs.push((await bus.publish(SUBJECT, 'no-id', 'info')).seq);
    await bus.publish('occitan.dispatch.someoneelse', 'other component', 'info'); // must not appear

    const { messages, hasMore } = await bus.history(SUBJECT, { sinceMs: Date.now() - 3_600_000, maxMessages: 100, ...BOUNDS });
    expect(hasMore).toBe(false);
    expect(messages.map((m) => m.sequence)).toEqual(seqs);
    expect(messages.map((m) => m.msg_id)).toEqual([1, 2, 3, 4].map((i) => id('list', i)).concat([null as unknown as string]));
    expect(messages.every((m) => m.subject === SUBJECT)).toBe(true);
    expect(messages[0].payload).toBe('{"task":"t1"}');
    const t = Date.parse(messages[0].published_at);
    expect(Math.abs(Date.now() - t)).toBeLessThan(60_000);
  });

  it('does NOT change a durable consumer (ack floor, pending, delivered, redelivered) and leaves no consumer behind', async () => {
    await jsm.streams.purge(STREAM_NAME);
    for (let i = 1; i <= 6; i++) await bus.publish(SUBJECT, `m${i}`, 'info', id('dur', i));
    // A component agent's own durable consumer: 2 delivered (1 acked, 1 left ack-pending), 4 still pending.
    await jsm.consumers.add(STREAM_NAME, { durable_name: AGENT, ack_policy: AckPolicy.Explicit, filter_subject: SUBJECT, ack_wait: 60_000_000_000 });
    const js = nc.jetstream();
    const agent = await js.consumers.get(STREAM_NAME, AGENT);
    const got = await agent.fetch({ max_messages: 2, expires: 3000 });
    let n = 0;
    for await (const m of got) { if (n++ === 0) m.ack(); }
    await new Promise((r) => setTimeout(r, 300));

    const before = await consumerState(AGENT);
    const namesBefore = await consumerNames();
    expect(before).toMatchObject({ num_ack_pending: 1, num_pending: 4 });

    const res = await bus.history(SUBJECT, { sinceMs: Date.now() - 3_600_000, maxMessages: 100, ...BOUNDS });
    expect(res.messages).toHaveLength(6);
    await new Promise((r) => setTimeout(r, 300));

    expect(await consumerState(AGENT)).toEqual(before);
    expect(await consumerNames()).toEqual(namesBefore); // the ephemeral consumer was deleted
  });

  it('is bounded: max_messages caps the result and has_more says there is more', async () => {
    await jsm.streams.purge(STREAM_NAME);
    for (let i = 1; i <= 6; i++) await bus.publish(SUBJECT, `m${i}`, 'info', id('cap', i));
    const since = Date.now() - 3_600_000;
    const capped = await bus.history(SUBJECT, { sinceMs: since, maxMessages: 3, ...BOUNDS });
    expect(capped.messages.map((m) => m.payload)).toEqual(['m1', 'm2', 'm3']);
    expect(capped.hasMore).toBe(true);
    const exact = await bus.history(SUBJECT, { sinceMs: since, maxMessages: 6, ...BOUNDS });
    expect(exact.messages).toHaveLength(6);
    expect(exact.hasMore).toBe(false);
  });

  it('truncates each payload to the byte bound and flags it', async () => {
    await jsm.streams.purge(STREAM_NAME);
    await bus.publish(SUBJECT, 'x'.repeat(5000), 'info', id('trunc', 'big'));
    await bus.publish(SUBJECT, 'small', 'info', id('trunc', 'small'));
    const { messages } = await bus.history(SUBJECT, { sinceMs: Date.now() - 3_600_000, maxMessages: 10, maxPayloadBytes: 2000 });
    expect(messages[0].payload).toHaveLength(2000);
    expect(messages[0].payload_truncated).toBe(true);
    expect(messages[1]).toMatchObject({ payload: 'small', payload_truncated: false });
  });

  it('only returns messages published at or after the start time, and returns promptly when there are none', async () => {
    await jsm.streams.purge(STREAM_NAME);
    await bus.publish(SUBJECT, 'old', 'info', id('since', 'old'));
    await new Promise((r) => setTimeout(r, 1500));
    const cutoff = Date.now();
    await new Promise((r) => setTimeout(r, 200));
    await bus.publish(SUBJECT, 'new', 'info', id('since', 'new'));
    const recent = await bus.history(SUBJECT, { sinceMs: cutoff, maxMessages: 10, ...BOUNDS });
    expect(recent.messages.map((m) => m.payload)).toEqual(['new']);

    const t0 = Date.now();
    const none = await bus.history(SUBJECT, { sinceMs: Date.now() + 60_000, maxMessages: 10, ...BOUNDS });
    expect(none).toEqual({ messages: [], hasMore: false });
    expect(Date.now() - t0).toBeLessThan(5000);
  });
});
