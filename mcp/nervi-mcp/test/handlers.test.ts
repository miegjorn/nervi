import { describe, expect, it } from 'vitest';
import { ValidationError, type ConsumerLag, type HistoryMessage, type HistoryOptions, type HistoryResult, type Qualifier, type ReceivedMessage, type SignalBus } from '../src/core.js';
import { handleDispatchHistory, handleDispatchLag, handlePublish, handleSubscribe } from '../src/handlers.js';

/** Records every publish and replays canned fetch results. */
class FakeBus implements SignalBus {
  published: Array<{ subject: string; payload: string; qualifier: Qualifier; msgId?: string }> = [];
  fetched: Array<{ subject: string; consumerName: string; maxMessages: number }> = [];
  fetchResult: ReceivedMessage[] = [];
  lagResult: ConsumerLag[] = [];
  lagQueried: string[] = [];
  historyResult: HistoryResult = { messages: [], hasMore: false };
  historyCalls: Array<{ subject: string; opts: HistoryOptions }> = [];

  async publish(subject: string, payload: string, qualifier: Qualifier, msgId?: string) {
    this.published.push({ subject, payload, qualifier, msgId });
    return { stream: 'OCCITAN', seq: this.published.length };
  }

  async fetch(subject: string, consumerName: string, maxMessages: number) {
    this.fetched.push({ subject, consumerName, maxMessages });
    return this.fetchResult;
  }

  async history(subject: string, opts: HistoryOptions) {
    this.historyCalls.push({ subject, opts });
    return this.historyResult;
  }

  async consumerLag(subject: string) {
    this.lagQueried.push(subject);
    return this.lagResult;
  }
}

function parse(result: { content: Array<{ text: string }> }) {
  return JSON.parse(result.content[0].text);
}

describe('handlePublish', () => {
  it('publishes a string payload with the qualifier carried through', async () => {
    const bus = new FakeBus();
    const result = await handlePublish(bus, {
      subject: 'occitan.ops.sre.alerts',
      payload: 'disk full on node-3',
      qualifier: 'info',
    });

    expect(bus.published).toEqual([
      { subject: 'occitan.ops.sre.alerts', payload: 'disk full on node-3', qualifier: 'info', msgId: undefined },
    ]);
    const body = parse(result);
    expect(body).toMatchObject({ published: true, subject: 'occitan.ops.sre.alerts', qualifier: 'info', stream: 'OCCITAN', seq: 1 });
    expect(body.msg_id).toBeUndefined();
  });

  it('JSON-encodes object payloads before handing them to the bus', async () => {
    const bus = new FakeBus();
    await handlePublish(bus, {
      subject: 'occitan.ops.sre.alerts',
      payload: { level: 'critical', node: 'node-3' },
      qualifier: 'data',
    });
    expect(bus.published[0].payload).toBe('{"level":"critical","node":"node-3"}');
  });

  it('passes msg_id to the bus and includes it in the result', async () => {
    const bus = new FakeBus();
    const msgId = 'dispatch-caissa-43-20260630';
    const result = await handlePublish(bus, {
      subject: 'occitan.dispatch.caissa',
      payload: { task: 'fix health endpoint' },
      qualifier: 'info',
      msg_id: msgId,
    });

    expect(bus.published[0].msgId).toBe(msgId);
    const body = parse(result);
    expect(body.msg_id).toBe(msgId);
    expect(body.published).toBe(true);
  });

  it('omits msg_id from result when not provided', async () => {
    const bus = new FakeBus();
    const result = await handlePublish(bus, {
      subject: 'occitan.ops.sre.alerts',
      payload: 'ping',
      qualifier: 'info',
    });
    const body = parse(result);
    expect('msg_id' in body).toBe(false);
  });

  it('rejects msg_id with whitespace', async () => {
    const bus = new FakeBus();
    await expect(
      handlePublish(bus, {
        subject: 'occitan.ops.sre.alerts',
        payload: 'ping',
        qualifier: 'info',
        msg_id: 'dispatch caissa 43',
      }),
    ).rejects.toThrow(ValidationError);
    expect(bus.published).toHaveLength(0);
  });

  it('rejects bad input before touching the bus', async () => {
    const bus = new FakeBus();
    await expect(handlePublish(bus, { subject: 'occitan.ops.x', payload: 'p', qualifier: 'nope' })).rejects.toThrow(
      ValidationError,
    );
    await expect(handlePublish(bus, { subject: 'bad.subject', payload: 'p', qualifier: 'info' })).rejects.toThrow(
      ValidationError,
    );
    expect(bus.published).toHaveLength(0);
  });
});

describe('handleSubscribe', () => {
  it('fetches via a durable consumer and returns formatted messages', async () => {
    const bus = new FakeBus();
    bus.fetchResult = [
      {
        sequence: 7,
        subject: 'occitan.ops.sre.alerts',
        qualifier: 'info',
        payload: 'disk full',
        timestamp: '2026-06-29T12:00:00.000Z',
      },
    ];

    const result = await handleSubscribe(bus, {
      subject: 'occitan.ops.sre.alerts',
      consumer_name: 'developer-consumer',
      max_messages: 5,
    });

    expect(bus.fetched).toEqual([
      { subject: 'occitan.ops.sre.alerts', consumerName: 'developer-consumer', maxMessages: 5 },
    ]);
    const body = parse(result);
    expect(body.count).toBe(1);
    expect(body.messages[0]).toMatchObject({ sequence: 7, qualifier: 'info', payload: 'disk full' });
  });

  it('defaults max_messages to 10', async () => {
    const bus = new FakeBus();
    await handleSubscribe(bus, { subject: 'occitan.ops.sre.alerts', consumer_name: 'dev' });
    expect(bus.fetched[0].maxMessages).toBe(10);
  });

  it('rejects bad consumer names before touching the bus', async () => {
    const bus = new FakeBus();
    await expect(
      handleSubscribe(bus, { subject: 'occitan.ops.sre.alerts', consumer_name: 'bad.name' }),
    ).rejects.toThrow(ValidationError);
    expect(bus.fetched).toHaveLength(0);
  });
});

describe('handleDispatchLag', () => {
  const lag = (over: Partial<ConsumerLag>): ConsumerLag => ({
    consumer: 'caissa-dispatch',
    filter_subject: 'occitan.dispatch.caissa',
    num_pending: 0,
    num_ack_pending: 0,
    num_redelivered: 0,
    last_delivered: null,
    last_acked: null,
    ...over,
  });

  it('queries occitan.dispatch.<component> and sums lag across consumers', async () => {
    const bus = new FakeBus();
    bus.lagResult = [
      lag({ consumer: 'a', num_pending: 2, num_ack_pending: 1, last_acked: '2026-11-28T10:00:00.000Z' }),
      lag({ consumer: 'b', num_pending: 3, num_ack_pending: 0, last_acked: '2026-11-28T12:00:00.000Z' }),
    ];
    const body = parse(await handleDispatchLag(bus, { component: 'caissa' }));
    expect(bus.lagQueried).toEqual(['occitan.dispatch.caissa']);
    expect(body).toMatchObject({
      component: 'caissa',
      subject: 'occitan.dispatch.caissa',
      total_pending: 5,
      total_ack_pending: 1,
      last_acked: '2026-11-28T12:00:00.000Z',
    });
    expect(body.consumers).toHaveLength(2);
    expect(body.verifiable).toBe(true);
  });

  it('flags delivery as unverifiable when no consumer is bound to the subject', async () => {
    const body = parse(await handleDispatchLag(new FakeBus(), { component: 'caissa' }));
    expect(body).toMatchObject({ consumers: [], total_pending: 0, last_acked: null, verifiable: false });
    expect(body.note).toMatch(/no durable consumer/i);
  });

  it.each([undefined, '', 'Caissa', 'a.b', 'a b', 'a>', '../x'])('rejects invalid component %j', async (component) => {
    await expect(handleDispatchLag(new FakeBus(), { component })).rejects.toBeInstanceOf(ValidationError);
  });
});

describe('handleDispatchHistory', () => {
  const NOW = Date.UTC(2026, 10, 29, 4, 0, 0);
  const msg = (seq: number, over: Partial<HistoryMessage> = {}): HistoryMessage => ({
    msg_id: `dispatch-caissa-${seq}-20261129`,
    subject: 'occitan.dispatch.caissa',
    sequence: seq,
    published_at: new Date(NOW - (10 - seq) * 60_000).toISOString(),
    payload: `{"task":"t${seq}"}`,
    payload_truncated: false,
    ...over,
  });

  it('reads occitan.dispatch.<component> from now minus since_minutes with the default bounds', async () => {
    const bus = new FakeBus();
    await handleDispatchHistory(bus, { component: 'caissa' }, () => NOW);
    expect(bus.historyCalls).toEqual([
      {
        subject: 'occitan.dispatch.caissa',
        opts: { sinceMs: NOW - 60 * 60_000, maxMessages: 200, maxPayloadBytes: 2000 },
      },
    ]);
  });

  it('honours since_minutes and max_messages', async () => {
    const bus = new FakeBus();
    await handleDispatchHistory(bus, { component: 'nervi', since_minutes: 15, max_messages: 7 }, () => NOW);
    expect(bus.historyCalls[0]).toEqual({
      subject: 'occitan.dispatch.nervi',
      opts: { sinceMs: NOW - 15 * 60_000, maxMessages: 7, maxPayloadBytes: 2000 },
    });
  });

  it('returns the envelope with the join keys, in the order the bus gave them', async () => {
    const bus = new FakeBus();
    bus.historyResult = { messages: [msg(1), msg(2, { msg_id: null })], hasMore: true };
    const body = parse(await handleDispatchHistory(bus, { component: 'caissa', since_minutes: 30 }, () => NOW));
    expect(body).toMatchObject({ component: 'caissa', subject: 'occitan.dispatch.caissa', since_minutes: 30, count: 2, has_more: true });
    expect(body.messages.map((m: HistoryMessage) => [m.sequence, m.msg_id])).toEqual([
      [1, 'dispatch-caissa-1-20261129'],
      [2, null],
    ]);
    expect(Object.keys(body.messages[0]).sort()).toEqual(['msg_id', 'payload', 'payload_truncated', 'published_at', 'sequence', 'subject']);
  });

  it('reports has_more=false and count=0 for an empty window', async () => {
    const body = parse(await handleDispatchHistory(new FakeBus(), { component: 'caissa' }, () => NOW));
    expect(body).toMatchObject({ count: 0, has_more: false, messages: [] });
  });

  it.each([undefined, '', 'Caissa', 'a.b', 'a b', 'a>', '../x', 5])('rejects invalid component %j', async (component) => {
    await expect(handleDispatchHistory(new FakeBus(), { component }, () => NOW)).rejects.toBeInstanceOf(ValidationError);
  });

  it.each([0, -1, 1.5, 10081, '10', NaN])('rejects invalid since_minutes %j', async (since_minutes) => {
    await expect(handleDispatchHistory(new FakeBus(), { component: 'caissa', since_minutes }, () => NOW)).rejects.toBeInstanceOf(ValidationError);
  });

  it.each([0, -3, 2.5, 1001, '5'])('rejects invalid max_messages %j', async (max_messages) => {
    await expect(handleDispatchHistory(new FakeBus(), { component: 'caissa', max_messages }, () => NOW)).rejects.toBeInstanceOf(ValidationError);
  });

  it('accepts the documented limits (1 and 10080 minutes; 1 and 1000 messages)', async () => {
    const bus = new FakeBus();
    await handleDispatchHistory(bus, { component: 'caissa', since_minutes: 1, max_messages: 1 }, () => NOW);
    await handleDispatchHistory(bus, { component: 'caissa', since_minutes: 10080, max_messages: 1000 }, () => NOW);
    expect(bus.historyCalls).toHaveLength(2);
  });
});
