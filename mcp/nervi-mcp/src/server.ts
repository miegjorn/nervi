#!/usr/bin/env node
/**
 * Nèrvi MCP server — exposes nervi_publish (N-2) and nervi_subscribe (N-3).
 * The actual tool logic lives in handlers.ts; this file only wires the MCP
 * SDK to a live NATS bus (stdio locally, Streamable HTTP in-cluster).
 */
import http from 'node:http';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import type { CallToolResult } from '@modelcontextprotocol/sdk/types.js';
import { z } from 'zod';
import { NatsBus } from './bus.js';
import { QUALIFIERS, SubjectBindingError, ValidationError, type SignalBus } from './core.js';
import { handleDispatchHistory, handleDispatchLag, handlePublish, handleSubscribe, type ToolResult } from './handlers.js';

async function toResult(fn: () => Promise<ToolResult>): Promise<CallToolResult> {
  try {
    return (await fn()) as CallToolResult;
  } catch (err) {
    if (err instanceof ValidationError) {
      return { content: [{ type: 'text', text: `Invalid input: ${err.message}` }], isError: true };
    }
    // The binding message is self-contained and actionable — surface it verbatim
    // rather than burying it under a generic "Bus error:" prefix.
    if (err instanceof SubjectBindingError) {
      return { content: [{ type: 'text', text: err.message }], isError: true };
    }
    const message = err instanceof Error ? err.message : String(err);
    return { content: [{ type: 'text', text: `Bus error: ${message}` }], isError: true };
  }
}

export function buildServer(bus: SignalBus): McpServer {
  const server = new McpServer({ name: 'nervi-mcp', version: '0.1.0' });

  server.registerTool(
    'nervi_publish',
    {
      title: 'Publish to a Nèrvi subject',
      description:
        'Publish a message to a NATS JetStream subject on the OCCITAN stream. ' +
        'The qualifier is embedded in the message headers (Nervi-Qualifier).',
      inputSchema: {
        subject: z.string().describe('Concrete subject under occitan.* (e.g. occitan.issues.nervi)'),
        payload: z
          .union([z.string(), z.record(z.string(), z.unknown())])
          .describe('Message body — string or JSON object'),
        qualifier: z
          .enum(QUALIFIERS)
          .describe('Signal qualifier — maps to a Farga node type'),
        msg_id: z
          .string()
          .optional()
          .describe(
            'Optional NATS deduplication key (Nats-Msg-Id header). ' +
            'The broker silently drops duplicate publishes with the same id within 1 hour. ' +
            'Convention (ADR-N-002): dispatch messages use dispatch-<component>-<issue>-<date>, ' +
            'e.g. dispatch-caissa-43-20260630.',
          ),
      },
    },
    (args) => toResult(() => handlePublish(bus, args)),
  );

  server.registerTool(
    'nervi_subscribe',
    {
      title: 'Fetch pending messages from a Nèrvi subject',
      description:
        'Fetch pending messages from a NATS JetStream subject via a durable pull consumer. ' +
        'Stateless — no long-running subscription. Creates the durable consumer on first use. ' +
        'A durable consumer is permanently bound to the subject it was first created with: ' +
        'reusing the same consumer_name for a different subject is rejected (it would silently ' +
        'deliver messages from the original subject). Use a unique consumer_name per subject — ' +
        'suggested convention <agent>-<subject-suffix>, e.g. guilhem-review-request-guilhem for ' +
        'occitan.review-request.guilhem.',
      inputSchema: {
        subject: z.string().describe('Concrete subject under occitan.* (e.g. occitan.issues.nervi)'),
        consumer_name: z
          .string()
          .describe(
            'Durable consumer identity (stable across calls). Must be unique per subject — a ' +
            'durable consumer keeps its original filter subject for life, so a name reused across ' +
            'subjects is rejected. Suggested format <agent>-<subject-suffix>, ' +
            'e.g. guilhem-review-request-guilhem.',
          ),
        max_messages: z
          .number()
          .int()
          .min(1)
          .max(1000)
          .default(10)
          .describe('Maximum messages to fetch (default 10)'),
      },
    },
    (args) => toResult(() => handleSubscribe(bus, args)),
  );

  server.registerTool(
    'nervi_dispatch_lag',
    {
      title: 'Dispatch delivery lag for a component',
      description:
        'Report JetStream consumer lag for occitan.dispatch.<component>: pending (undelivered) and ' +
        'ack-pending (delivered, not acked) counts plus last delivered/acked timestamps, per durable ' +
        'consumer. Use before re-dispatching to tell "delivered" from "possibly dropped". ' +
        'verifiable=false means no durable consumer is bound to the subject, so delivery cannot be confirmed.',
      inputSchema: {
        component: z.string().describe('Component name, e.g. "caissa" (subject occitan.dispatch.caissa)'),
      },
    },
    (args) => toResult(() => handleDispatchLag(bus, args)),
  );

  server.registerTool(
    'nervi_dispatch_history',
    {
      title: 'List recent dispatches for a component (read-only)',
      description:
        'List recent messages on occitan.dispatch.<component>, oldest first, with msg_id (the Nats-Msg-Id ' +
        'header, null if the publisher set none), stream sequence, broker publish time and a bounded payload. ' +
        'Strictly read-only: it uses an ephemeral ordered consumer that is deleted afterwards, so it never ' +
        'advances or disturbs any component agent\'s durable consumer (unlike nervi_subscribe). ' +
        'Join key for comparing dispatches with <component>-dispatch-ack signals: msg_id, falling back to sequence. ' +
        'Bounded: since_minutes 1-10080 (default 60), max_messages 1-1000 (default 200, has_more=true when capped), ' +
        'payload cut to 2000 bytes (payload_truncated).',
      inputSchema: {
        component: z.string().describe('Component name, e.g. "caissa" (subject occitan.dispatch.caissa)'),
        since_minutes: z.number().int().min(1).max(10080).optional().describe('Look back this many minutes (default 60)'),
        max_messages: z.number().int().min(1).max(1000).optional().describe('Maximum messages to return (default 200)'),
      },
    },
    (args) => toResult(() => handleDispatchHistory(bus, args)),
  );

  return server;
}

/** /health payload: 503 when the NATS connection is permanently closed so the liveness probe restarts the pod. */
export function healthResponse(bus: SignalBus): { status: number; body: { status: string } } {
  if (bus.isHealthy && !bus.isHealthy()) {
    return { status: 503, body: { status: 'nats_disconnected' } };
  }
  return { status: 200, body: { status: 'ok' } };
}

/** Read and JSON-parse a request body. */
function readJsonBody(req: http.IncomingMessage): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on('data', (c) => chunks.push(c as Buffer));
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8');
      if (!raw) return resolve(undefined);
      try {
        resolve(JSON.parse(raw));
      } catch (e) {
        reject(e);
      }
    });
    req.on('error', reject);
  });
}

/**
 * Stateless Streamable HTTP transport — one fresh server+transport per POST.
 * Used by the in-cluster Deployment so agents can reach the tools over HTTP.
 */
async function startHttp(bus: SignalBus, port: number): Promise<void> {
  const httpServer = http.createServer(async (req, res) => {
    const url = (req.url ?? '').split('?')[0];

    if (req.method === 'GET' && url === '/health') {
      const { status, body } = healthResponse(bus);
      res.writeHead(status, { 'content-type': 'application/json' });
      res.end(JSON.stringify(body));
      return;
    }

    if (req.method === 'POST' && url === '/mcp') {
      const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined });
      const server = buildServer(bus);
      res.on('close', () => {
        void transport.close();
        void server.close();
      });
      try {
        await server.connect(transport);
        await transport.handleRequest(req, res, await readJsonBody(req));
      } catch (err) {
        if (!res.headersSent) {
          res.writeHead(500, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: err instanceof Error ? err.message : String(err) }));
        }
      }
      return;
    }

    res.writeHead(404, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'not found' }));
  });

  await new Promise<void>((resolve) => httpServer.listen(port, resolve));
  console.error(`nervi-mcp listening on :${port} (streamable-http)`);
}

async function main(): Promise<void> {
  const bus = await NatsBus.connect();
  const transport = process.env.NERVI_MCP_TRANSPORT ?? 'stdio';

  if (transport === 'http') {
    const port = Number(process.env.PORT ?? 8080);
    await startHttp(bus, port);
    return;
  }

  const server = buildServer(bus);
  await server.connect(new StdioServerTransport());
}

// Only run when invoked directly (not when imported by tests).
const isMain = process.argv[1] && import.meta.url === `file://${process.argv[1]}`;
if (isMain) {
  main().catch((err) => {
    console.error('nervi-mcp failed to start:', err);
    process.exit(1);
  });
}
