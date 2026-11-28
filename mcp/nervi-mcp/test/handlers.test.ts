import { describe, expect, it } from 'vitest';
import { ValidationError, type ConsumerLag, type Qualifier, type ReceivedMessage, type SignalBus } from '../src/core.js';
import { handleDispatchLag, handlePublish, handleSubscribe } from '../src/handlers.js';

/** Records every publish and replays canned fetch results. */
class FakeBus implements SignalBus {
  published: Array<{ subject: string; payload: string; qualifier: Qualifier; msgId?: string }> = [];
  fetched: Array<{ subject: string; consumerName: string; maxMessages: number }> = [];
  fetchResult: ReceivedMessage[] = [];
  lagResult: ConsumerLag[] = [];
  lagQueried: string[] = [];

  async publish(subject: string, payload: string, qualifier: Qualifier, msgId?: string) {
    this.published.push({ subject, payload, qualifier, msgId });
    return { stream: 'OCCITAN', seq: this.published.length };
  }

  async fetch(subject: string, consumerName: string, maxMessages: number) {
    this.fetched.push({ subject, consumerName, maxMessages });
    return this.fetchResult;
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
