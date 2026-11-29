/**
 * Nèrvi MCP — core domain logic.
 *
 * Pure, NATS-independent building blocks shared by the publish/subscribe
 * handlers and the NATS bus adapter. Keeping this layer free of any NATS
 * import is what lets the handler logic be unit-tested against a fake bus.
 */

/** Qualifier vocabulary — maps directly onto Farga node types. */
export const QUALIFIERS = ['info', 'cross-project', 'data'] as const;
export type Qualifier = (typeof QUALIFIERS)[number];

/** Header carrying the qualifier on every Nèrvi message. */
export const QUALIFIER_HEADER = 'Nervi-Qualifier';
/** Header carrying the publish-time ISO-8601 timestamp. */
export const TIMESTAMP_HEADER = 'Nervi-Timestamp';
/**
 * Standard NATS JetStream deduplication header. When present on a publish,
 * the broker silently drops any subsequent publish with the same value that
 * arrives within the stream's duplicate_window (currently 1 hour).
 *
 * Convention (see ADR-N-002): dispatch messages use the format
 *   dispatch-<component>-<issue-number>-<date>
 * e.g. `dispatch-fondament-7-20260630`. This makes duplicate dispatches of the
 * same issue on the same calendar day idempotent at the broker layer.
 */
export const MSG_ID_HEADER = 'Nats-Msg-Id';

/** The single durable JetStream stream backing all operational topics. */
export const STREAM_NAME = 'OCCITAN';
/** Subjects captured by the OCCITAN stream (covers occitan.ops.sre.alerts, etc.). */
export const STREAM_SUBJECTS = ['occitan.>'];

/** Raised when tool input fails validation. Carries no NATS state. */
export class ValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ValidationError';
  }
}

/**
 * Raised when a durable consumer already exists but is bound to a different
 * filter subject than the caller asked for.
 *
 * NATS JetStream durable consumers retain their original filter subject for the
 * lifetime of the consumer name: attaching to an existing consumer ignores the
 * `filter_subject` you pass and silently delivers messages from whatever subject
 * the consumer was first created with. That is a silent failure — the caller
 * receives messages from the wrong subject with no error. This exception turns
 * that silence into an explicit, actionable error.
 */
export class SubjectBindingError extends Error {
  constructor(
    readonly consumerName: string,
    readonly boundSubject: string,
    readonly requestedSubject: string,
  ) {
    super(subjectBindingErrorMessage(consumerName, boundSubject, requestedSubject));
    this.name = 'SubjectBindingError';
  }
}

/**
 * Build the human-facing message for a consumer/subject binding mismatch. Pure
 * and NATS-independent so the exact wording can be unit-tested. The suggested
 * convention makes each consumer name unique per subject: `<agent>-<subject-suffix>`,
 * derived by dropping the `occitan.` prefix and replacing dots with dashes.
 */
export function subjectBindingErrorMessage(
  consumerName: string,
  boundSubject: string,
  requestedSubject: string,
): string {
  const suffix = requestedSubject.replace(/^occitan\./, '').replace(/\./g, '-');
  const agent = consumerName.split('-')[0] || consumerName;
  const suggestion = `${agent}-${suffix}`;
  return (
    `Consumer '${consumerName}' is bound to subject '${boundSubject}', not '${requestedSubject}'. ` +
    `Use a different consumer_name for each subject ` +
    `(suggested convention: '<agent>-<subject-suffix>', e.g. '${suggestion}').`
  );
}

export function isQualifier(value: unknown): value is Qualifier {
  return typeof value === 'string' && (QUALIFIERS as readonly string[]).includes(value);
}

export function assertQualifier(value: unknown): Qualifier {
  if (!isQualifier(value)) {
    throw new ValidationError(
      `qualifier must be one of ${QUALIFIERS.join(' | ')}, got ${JSON.stringify(value)}`,
    );
  }
  return value;
}

/**
 * A subject must be non-empty, whitespace-free, and live under a configured
 * stream subject prefix. We only accept `occitan.*` because that is what the
 * OCCITAN stream captures — publishing elsewhere would silently drop.
 */
export function assertSubject(value: unknown): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new ValidationError('subject must be a non-empty string');
  }
  if (/\s/.test(value)) {
    throw new ValidationError(`subject must not contain whitespace, got ${JSON.stringify(value)}`);
  }
  if (value.includes('>') || value.includes('*')) {
    throw new ValidationError('subject must be a concrete subject, not a wildcard');
  }
  if (!value.startsWith('occitan.')) {
    throw new ValidationError(
      `subject must live under an OCCITAN stream prefix (${STREAM_SUBJECTS.join(', ')}), got ${value}`,
    );
  }
  return value;
}

/**
 * Normalize a payload to the wire string. Strings pass through unchanged;
 * anything else is JSON-encoded so structured payloads round-trip.
 */
export function normalizePayload(payload: unknown): string {
  if (typeof payload === 'string') return payload;
  if (payload === undefined || payload === null) {
    throw new ValidationError('payload is required');
  }
  return JSON.stringify(payload);
}

export function assertMaxMessages(value: unknown): number {
  const n = value === undefined ? 10 : value;
  if (typeof n !== 'number' || !Number.isInteger(n) || n < 1 || n > 1000) {
    throw new ValidationError('max_messages must be an integer between 1 and 1000');
  }
  return n;
}

export function assertConsumerName(value: unknown): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new ValidationError('consumer_name must be a non-empty string');
  }
  // NATS durable names forbid these characters.
  if (/[.*>\s/\\]/.test(value)) {
    throw new ValidationError(
      `consumer_name must not contain whitespace or any of . * > / \\, got ${JSON.stringify(value)}`,
    );
  }
  return value;
}

/** Dispatch subjects are `occitan.dispatch.<component>`. */
export const DISPATCH_SUBJECT_PREFIX = 'occitan.dispatch.';

/** A component name: lowercase alphanumerics and dashes (no dots — it is one subject token). */
export function assertComponent(value: unknown): string {
  if (typeof value !== 'string' || !/^[a-z0-9][a-z0-9-]*$/.test(value)) {
    throw new ValidationError(
      `component must be a lowercase name of letters, digits and dashes (e.g. "caissa"), got ${JSON.stringify(value)}`,
    );
  }
  return value;
}

/**
 * Validate a Nats-Msg-Id value. Must be a non-empty string without whitespace.
 * Returns the value unchanged on success, or undefined if value is undefined.
 */
export function assertMsgId(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string' || value.length === 0) {
    throw new ValidationError('msg_id must be a non-empty string when provided');
  }
  if (/\s/.test(value)) {
    throw new ValidationError(`msg_id must not contain whitespace, got ${JSON.stringify(value)}`);
  }
  return value;
}

/** Build the header map embedded on a published message. */
export function buildHeaders(
  qualifier: Qualifier,
  timestamp: string,
  msgId?: string,
): Record<string, string> {
  const headers: Record<string, string> = {
    [QUALIFIER_HEADER]: qualifier,
    [TIMESTAMP_HEADER]: timestamp,
  };
  if (msgId !== undefined) {
    headers[MSG_ID_HEADER] = msgId;
  }
  return headers;
}

/** Result of a successful publish, as surfaced to the MCP caller. */
export interface PublishResult {
  stream: string;
  seq: number;
}

/** Delivery state of one durable consumer bound to a subject. Timestamps are ISO-8601 or null. */
export interface ConsumerLag {
  consumer: string;
  filter_subject: string;
  /** Messages not yet delivered to the consumer. */
  num_pending: number;
  /** Messages delivered but not yet acknowledged. */
  num_ack_pending: number;
  num_redelivered: number;
  last_delivered: string | null;
  last_acked: string | null;
}

/** Bounds for nervi_dispatch_history (#63). The OCCITAN stream keeps 7 days (10080 min). */
export const HISTORY_DEFAULT_SINCE_MINUTES = 60;
export const HISTORY_MAX_SINCE_MINUTES = 10_080;
export const HISTORY_DEFAULT_MAX_MESSAGES = 200;
export const HISTORY_MAX_MESSAGES = 1000;
/** Each payload is cut to this many bytes (flagged with payload_truncated). */
export const HISTORY_MAX_PAYLOAD_BYTES = 2000;

/** One dispatch as listed by nervi_dispatch_history. `msg_id` and `sequence` are the join keys. */
export interface HistoryMessage {
  /** The Nats-Msg-Id header, or null when the publisher set none (then `sequence` is the only key). */
  msg_id: string | null;
  subject: string;
  /** Stream sequence number. */
  sequence: number;
  /** The broker's publish timestamp, ISO-8601. */
  published_at: string;
  /** Payload, cut to HISTORY_MAX_PAYLOAD_BYTES. */
  payload: string;
  payload_truncated: boolean;
}

export interface HistoryOptions {
  /** Only messages published at or after this instant (epoch ms). */
  sinceMs: number;
  maxMessages: number;
  maxPayloadBytes: number;
}

export interface HistoryResult {
  /** Oldest first. */
  messages: HistoryMessage[];
  /** True when more than `maxMessages` matched (the result was capped). */
  hasMore: boolean;
}

/** since_minutes: an integer within 1 … HISTORY_MAX_SINCE_MINUTES (default 60). */
export function assertSinceMinutes(value: unknown): number {
  const n = value === undefined ? HISTORY_DEFAULT_SINCE_MINUTES : value;
  if (typeof n !== 'number' || !Number.isInteger(n) || n < 1 || n > HISTORY_MAX_SINCE_MINUTES) {
    throw new ValidationError(`since_minutes must be an integer between 1 and ${HISTORY_MAX_SINCE_MINUTES}`);
  }
  return n;
}

/** max_messages for the history tool: an integer within 1 … HISTORY_MAX_MESSAGES (default 200). */
export function assertHistoryLimit(value: unknown): number {
  const n = value === undefined ? HISTORY_DEFAULT_MAX_MESSAGES : value;
  if (typeof n !== 'number' || !Number.isInteger(n) || n < 1 || n > HISTORY_MAX_MESSAGES) {
    throw new ValidationError(`max_messages must be an integer between 1 and ${HISTORY_MAX_MESSAGES}`);
  }
  return n;
}

/** A message fetched from the bus, in the shape returned to the MCP caller. */
export interface ReceivedMessage {
  sequence: number;
  subject: string;
  qualifier: string | null;
  payload: string;
  timestamp: string;
  /** Nats-Msg-Id the publisher set (e.g. dispatch-<component>-<n>-<date>), or null if none. */
  msg_id: string | null;
}

/**
 * The signal bus seam. The real implementation (NatsBus) wraps NATS
 * JetStream; tests substitute a fake. Handlers depend only on this.
 */
export interface SignalBus {
  publish(subject: string, payload: string, qualifier: Qualifier, msgId?: string): Promise<PublishResult>;
  fetch(subject: string, consumerName: string, maxMessages: number): Promise<ReceivedMessage[]>;
  /** Delivery lag of every durable consumer whose filter is exactly `subject`. */
  consumerLag(subject: string): Promise<ConsumerLag[]>;
  /**
   * Read-only listing of the messages on `subject` published since `opts.sinceMs`, oldest first
   * (#63). Must not create, advance or otherwise disturb any durable consumer.
   */
  history(subject: string, opts: HistoryOptions): Promise<HistoryResult>;
  /** Optional liveness probe: false once the underlying connection is permanently closed. */
  isHealthy?(): boolean;
}
