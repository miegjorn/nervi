/**
 * Nèrvi MCP — NATS JetStream bus adapter.
 *
 * The only module that imports `nats`. It implements the SignalBus seam over a
 * JetStream connection: publishing carries the qualifier in a message header,
 * and subscribing uses a durable pull consumer fetched statelessly (no
 * long-running subscription). Stream/consumer creation is idempotent.
 */
import {
  AckPolicy,
  connect,
  DeliverPolicy,
  headers as natsHeaders,
  StringCodec,
  type ConnectionOptions,
  type ConsumerInfo,
  type JetStreamClient,
  type JetStreamManager,
  type NatsConnection,
} from 'nats';
import {
  buildHeaders,
  MSG_ID_HEADER,
  QUALIFIER_HEADER,
  STREAM_NAME,
  SubjectBindingError,
  type ConsumerLag,
  type HistoryMessage,
  type HistoryOptions,
  type HistoryResult,
  TIMESTAMP_HEADER,
  type PublishResult,
  type Qualifier,
  type ReceivedMessage,
  type SignalBus,
} from './core.js';

const sc = StringCodec();

export const DEFAULT_NATS_URL = 'nats://nervi-nats.nervi.svc.cluster.local:4222';

/** How long a pull fetch waits for messages before returning what it has. */
const FETCH_EXPIRES_MS = 5_000;
/** How long a history read waits when fewer messages are available than requested. */
const HISTORY_FETCH_EXPIRES_MS = 2_000;
/** If deleting the ephemeral history consumer fails, the server drops it after this (ms). */
const HISTORY_INACTIVE_MS = 60_000;

/**
 * Extract the single filter subject a consumer is bound to. Consumers created
 * by this bus always use the singular `filter_subject`, but a consumer created
 * elsewhere may use the plural `filter_subjects` array — read whichever is set.
 * Returns '' for an unfiltered consumer (binds the whole stream).
 */
function consumerFilterSubject(info: ConsumerInfo): string {
  const { filter_subject, filter_subjects } = info.config;
  if (filter_subject) return filter_subject;
  if (filter_subjects && filter_subjects.length === 1) return filter_subjects[0];
  return filter_subject ?? '';
}

/**
 * Connection options. nats.js gives up after 10 reconnect attempts (~20s) and
 * closes the connection for good, after which every publish fails with
 * CONNECTION_CLOSED (#26). Retry forever instead.
 */
export function natsConnectOptions(url: string): ConnectionOptions {
  return {
    servers: url,
    name: 'nervi-mcp',
    maxReconnectAttempts: -1,
    reconnectTimeWait: 2_000,
    // Also retry the FIRST connection: when the pod starts before NATS is ready, a refused
    // first connect used to throw and crash-loop the pod (#50).
    waitOnFirstConnect: true,
  };
}

/** nats.js reports consumer activity as epoch nanoseconds (0/absent = never). */
function nanosToIso(n: unknown): string | null {
  if (typeof n === 'string') return n.startsWith('0001-') ? null : n;
  if (typeof n !== 'number' || !(n > 0)) return null;
  return new Date(n / 1_000_000).toISOString();
}

export class NatsBus implements SignalBus {
  private constructor(
    private readonly nc: NatsConnection,
    private readonly js: JetStreamClient,
    private readonly jsm: JetStreamManager,
  ) {}

  static async connect(url: string = process.env.NATS_URL ?? DEFAULT_NATS_URL): Promise<NatsBus> {
    const nc = await connect(natsConnectOptions(url));
    const js = nc.jetstream();
    // checkAPI:false — don't call the JetStream account API at connect (it fails while the
    // connection is still being established); calls are made lazily on first use.
    const jsm = await nc.jetstreamManager({ checkAPI: false });
    return new NatsBus(nc, js, jsm);
  }

  /** False once the connection is permanently closed (publishes would fail CONNECTION_CLOSED). */
  isHealthy(): boolean {
    return !this.nc.isClosed();
  }

  async close(): Promise<void> {
    await this.nc.drain();
  }

  async publish(subject: string, payload: string, qualifier: Qualifier, msgId?: string): Promise<PublishResult> {
    const timestamp = new Date().toISOString();
    const h = natsHeaders();
    for (const [key, value] of Object.entries(buildHeaders(qualifier, timestamp, msgId))) {
      h.set(key, value);
    }
    const ack = await this.js.publish(subject, sc.encode(payload), { headers: h });
    return { stream: ack.stream, seq: ack.seq };
  }

  async fetch(subject: string, consumerName: string, maxMessages: number): Promise<ReceivedMessage[]> {
    await this.ensureConsumer(subject, consumerName);
    const consumer = await this.js.consumers.get(STREAM_NAME, consumerName);

    // Guard against silent subject mismatch: a durable consumer keeps its
    // original filter subject for the lifetime of the consumer name, so
    // attaching to a pre-existing consumer bound to another subject would
    // deliver the wrong messages with no error. Fetch the live config and
    // refuse to hand back messages if the binding does not match the request.
    const boundSubject = consumerFilterSubject(await consumer.info());
    if (boundSubject !== subject) {
      throw new SubjectBindingError(consumerName, boundSubject, subject);
    }

    const out: ReceivedMessage[] = [];
    const messages = await consumer.fetch({ max_messages: maxMessages, expires: FETCH_EXPIRES_MS });
    for await (const m of messages) {
      const qualifier = m.headers?.get(QUALIFIER_HEADER) || null;
      const headerTs = m.headers?.get(TIMESTAMP_HEADER);
      const timestamp = headerTs || new Date(m.info.timestampNanos / 1_000_000).toISOString();
      out.push({
        sequence: m.seq,
        subject: m.subject,
        qualifier,
        payload: sc.decode(m.data),
        timestamp,
        msg_id: m.headers?.get(MSG_ID_HEADER) || null,
      });
      m.ack();
    }
    return out;
  }

  /**
   * #63: read-only history. Uses an EPHEMERAL ORDERED consumer — no durable name, ack policy none,
   * memory storage, filtered to one subject, started at `sinceMs` — so it cannot advance, steal or
   * redeliver anything on a component agent's durable consumer. It is deleted when done, and the
   * server drops it after HISTORY_INACTIVE_MS if the delete fails.
   */
  async history(subject: string, opts: HistoryOptions): Promise<HistoryResult> {
    const consumer = await this.js.consumers.get(STREAM_NAME, {
      filterSubjects: [subject],
      deliver_policy: DeliverPolicy.StartTime,
      opt_start_time: new Date(opts.sinceMs).toISOString(),
      inactive_threshold: HISTORY_INACTIVE_MS,
    });
    const messages: HistoryMessage[] = [];
    try {
      const want = opts.maxMessages + 1; // one extra tells us whether there is more
      const batch = await consumer.fetch({ max_messages: want, expires: HISTORY_FETCH_EXPIRES_MS });
      for await (const m of batch) {
        const truncated = m.data.length > opts.maxPayloadBytes;
        messages.push({
          msg_id: m.headers?.get(MSG_ID_HEADER) || null,
          subject: m.subject,
          sequence: m.seq,
          published_at: new Date(m.info.timestampNanos / 1_000_000).toISOString(),
          payload: sc.decode(truncated ? m.data.subarray(0, opts.maxPayloadBytes) : m.data),
          payload_truncated: truncated,
        });
        if (messages.length >= want || m.info.pending === 0) break; // nothing more to wait for
      }
    } finally {
      try {
        await consumer.delete();
      } catch {
        /* already gone, or the server will reap it after the inactive threshold */
      }
    }
    const hasMore = messages.length > opts.maxMessages;
    return { messages: hasMore ? messages.slice(0, opts.maxMessages) : messages, hasMore };
  }

  async consumerLag(subject: string): Promise<ConsumerLag[]> {
    const out: ConsumerLag[] = [];
    for await (const info of this.jsm.consumers.list(STREAM_NAME)) {
      const filters = info.config.filter_subjects?.length
        ? info.config.filter_subjects
        : info.config.filter_subject
          ? [info.config.filter_subject]
          : [];
      if (!filters.includes(subject)) continue;
      out.push({
        consumer: info.name,
        filter_subject: subject,
        num_pending: info.num_pending,
        num_ack_pending: info.num_ack_pending,
        num_redelivered: info.num_redelivered,
        last_delivered: nanosToIso(info.delivered.last_active),
        last_acked: nanosToIso(info.ack_floor.last_active),
      });
    }
    return out;
  }

  /** Create the durable pull consumer for this subject if it is absent. */
  private async ensureConsumer(subject: string, consumerName: string): Promise<void> {
    try {
      await this.jsm.consumers.info(STREAM_NAME, consumerName);
    } catch {
      await this.jsm.consumers.add(STREAM_NAME, {
        durable_name: consumerName,
        ack_policy: AckPolicy.Explicit,
        filter_subject: subject,
      });
    }
  }
}
