/**
 * #26 — a NATS outage longer than nats.js's default reconnect budget
 * (10 attempts x 2s) closes the connection permanently. The process stayed up
 * and /health kept answering 200, so Kubernetes never restarted the pod and
 * every publish failed with CONNECTION_CLOSED.
 */
import { describe, expect, it } from 'vitest';
import { natsConnectOptions } from '../src/bus.js';
import { healthResponse } from '../src/server.js';
import type { SignalBus } from '../src/core.js';

describe('natsConnectOptions', () => {
  it('reconnects forever instead of giving up after the default 10 attempts', () => {
    const opts = natsConnectOptions('nats://x:4222');
    expect(opts.maxReconnectAttempts).toBe(-1);
    expect(opts.servers).toBe('nats://x:4222');
  });

  it('keeps retrying the FIRST connection instead of failing when NATS is not up yet (#50)', () => {
    expect(natsConnectOptions('nats://x:4222').waitOnFirstConnect).toBe(true);
  });
});

describe('healthResponse', () => {
  const base = {
    publish: async () => ({ stream: 's', seq: 1 }),
    fetch: async () => [],
    consumerLag: async () => [],
    history: async () => ({ messages: [], hasMore: false }),
  } satisfies SignalBus;

  it('is 200 when the bus has no health probe (test fakes)', () => {
    expect(healthResponse(base).status).toBe(200);
  });

  it('is 200 when the bus reports healthy', () => {
    expect(healthResponse({ ...base, isHealthy: () => true }).status).toBe(200);
  });

  it('is 503 when the NATS connection is closed, so liveness restarts the pod', () => {
    const r = healthResponse({ ...base, isHealthy: () => false });
    expect(r.status).toBe(503);
    expect(r.body).toEqual({ status: 'nats_disconnected' });
  });
});
