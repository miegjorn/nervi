/**
 * Nèrvi MCP — tool handlers.
 *
 * These translate raw MCP tool arguments into validated bus operations and
 * format the bus result back into an MCP CallToolResult. They depend only on
 * the SignalBus seam, so they are fully unit-testable with a fake bus.
 */
import {
  assertComponent,
  assertConsumerName,
  assertHistoryLimit,
  assertSinceMinutes,
  HISTORY_MAX_PAYLOAD_BYTES,
  DISPATCH_SUBJECT_PREFIX,
  assertMaxMessages,
  assertMsgId,
  assertQualifier,
  assertSubject,
  normalizePayload,
  type ReceivedMessage,
  type SignalBus,
} from './core.js';

/** Minimal MCP CallToolResult shape we emit. */
export interface ToolResult {
  content: Array<{ type: 'text'; text: string }>;
  isError?: boolean;
  structuredContent?: Record<string, unknown>;
}

function jsonResult(value: unknown): ToolResult {
  const structuredContent = value as Record<string, unknown>;
  return {
    content: [{ type: 'text', text: JSON.stringify(value, null, 2) }],
    structuredContent,
  };
}

export interface PublishArgs {
  subject?: unknown;
  payload?: unknown;
  qualifier?: unknown;
  /**
   * Optional NATS deduplication key. When provided, set as the `Nats-Msg-Id`
   * header on the published message. The broker silently drops any subsequent
   * publish with the same value within the stream's duplicate_window (1 hour).
   *
   * Convention (ADR-N-002): dispatch messages use
   *   `dispatch-<component>-<issue-number>-<date>` e.g. `dispatch-caissa-43-20260630`.
   */
  msg_id?: unknown;
}

/** N-2: publish a message to an OCCITAN subject with an embedded qualifier. */
export async function handlePublish(bus: SignalBus, args: PublishArgs): Promise<ToolResult> {
  const subject = assertSubject(args.subject);
  const qualifier = assertQualifier(args.qualifier);
  const payload = normalizePayload(args.payload);
  const msgId = assertMsgId(args.msg_id);

  const result = await bus.publish(subject, payload, qualifier, msgId);
  return jsonResult({
    published: true,
    subject,
    qualifier,
    ...(msgId !== undefined ? { msg_id: msgId } : {}),
    stream: result.stream,
    seq: result.seq,
  });
}

export interface SubscribeArgs {
  subject?: unknown;
  consumer_name?: unknown;
  max_messages?: unknown;
}

/** N-3: fetch pending messages from an OCCITAN subject via a durable consumer. */
export async function handleSubscribe(bus: SignalBus, args: SubscribeArgs): Promise<ToolResult> {
  const subject = assertSubject(args.subject);
  const consumerName = assertConsumerName(args.consumer_name);
  const maxMessages = assertMaxMessages(args.max_messages);

  const messages: ReceivedMessage[] = await bus.fetch(subject, consumerName, maxMessages);
  return jsonResult({
    subject,
    consumer_name: consumerName,
    count: messages.length,
    messages,
  });
}

export interface DispatchLagArgs {
  component?: unknown;
}

/**
 * #21: report delivery lag for `occitan.dispatch.<component>` so a dispatcher can
 * tell "delivered and acked" from "pending / possibly dropped" before re-dispatching.
 * Only durable consumers whose filter is exactly that subject are counted.
 */
export async function handleDispatchLag(bus: SignalBus, args: DispatchLagArgs): Promise<ToolResult> {
  const component = assertComponent(args.component);
  const subject = `${DISPATCH_SUBJECT_PREFIX}${component}`;
  const consumers = await bus.consumerLag(subject);

  const lastAcked = consumers.reduce<string | null>(
    (latest, c) => (c.last_acked !== null && (latest === null || c.last_acked > latest) ? c.last_acked : latest),
    null,
  );
  return jsonResult({
    component,
    subject,
    verifiable: consumers.length > 0,
    total_pending: consumers.reduce((n, c) => n + c.num_pending, 0),
    total_ack_pending: consumers.reduce((n, c) => n + c.num_ack_pending, 0),
    last_acked: lastAcked,
    consumers,
    ...(consumers.length === 0
      ? { note: `No durable consumer is bound to ${subject}; delivery cannot be verified (treat dispatches as best-effort).` }
      : {}),
  });
}

export interface DispatchHistoryArgs {
  component?: unknown;
  since_minutes?: unknown;
  max_messages?: unknown;
}

/**
 * #63: list recent dispatches on occitan.dispatch.<component> (msg_id, sequence, publish time,
 * bounded payload) WITHOUT touching any consumer — the join input for comparing dispatches against
 * `<component>-dispatch-ack` signals (#22). `now` is injectable for tests.
 */
export async function handleDispatchHistory(
  bus: SignalBus,
  args: DispatchHistoryArgs,
  now: () => number = Date.now,
): Promise<ToolResult> {
  const component = assertComponent(args.component);
  const sinceMinutes = assertSinceMinutes(args.since_minutes);
  const maxMessages = assertHistoryLimit(args.max_messages);
  const subject = `${DISPATCH_SUBJECT_PREFIX}${component}`;

  const { messages, hasMore } = await bus.history(subject, {
    sinceMs: now() - sinceMinutes * 60_000,
    maxMessages,
    maxPayloadBytes: HISTORY_MAX_PAYLOAD_BYTES,
  });
  return jsonResult({
    component,
    subject,
    since_minutes: sinceMinutes,
    count: messages.length,
    has_more: hasMore,
    messages,
  });
}
