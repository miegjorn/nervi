// Run: node --test helm/nervi/files/farga-signal.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { run } from './farga-signal.mjs';

const base = { FARGA_URL: 'http://farga:7500/', FARGA_AUTH_TOKEN: 'sekret-token-123', FARGA_PROJECT: 'nervi', STREAM_NAME: 'OCCITAN', SIGNAL_SOURCE: 'nervi-stream-provision' };
const status = (s) => async () => s;
const capture = () => { const lines = []; return { lines, log: (...a) => lines.push(a.join(' ')) }; };
const okFetch = (calls) => async (url, opts) => { calls.push({ url, opts }); return { ok: true, status: 200 }; };

test('success: POSTs one well-formed signal with bearer auth, exits 0', async () => {
  const calls = []; const { lines, log } = capture();
  const code = await run(base, okFetch(calls), status('created\n'), log);
  assert.equal(code, 0);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, 'http://farga:7500/signals');
  assert.equal(calls[0].opts.method, 'POST');
  assert.equal(calls[0].opts.headers.authorization, 'Bearer sekret-token-123');
  const body = JSON.parse(calls[0].opts.body);
  assert.equal(body.project, 'nervi');
  assert.equal(body.signals.length, 1);
  assert.equal(body.signals[0].project, 'nervi');
  assert.equal(body.signals[0].source, 'nervi-stream-provision');
  assert.match(body.signals[0].content, /OCCITAN.*created/);
  assert.ok(!lines.join('\n').includes('sekret-token-123'));
});

test('updated is also success', async () => {
  const calls = [];
  assert.equal(await run(base, okFetch(calls), status('updated'), () => {}), 0);
  assert.match(JSON.parse(calls[0].opts.body).signals[0].content, /updated/);
});

test('provision failure: sends a failure signal and exits 1 so the Job still fails', async () => {
  const calls = [];
  const code = await run(base, okFetch(calls), status('failed'), () => {});
  assert.equal(code, 1);
  assert.match(JSON.parse(calls[0].opts.body).signals[0].content, /FAILED/);
});

test('missing/unreadable status file is treated as failure (exit 1)', async () => {
  const code = await run(base, okFetch([]), async () => { throw new Error('ENOENT'); }, () => {});
  assert.equal(code, 1);
});

test('skips silently (no request) when FARGA_URL or token is absent; exit code still reflects provisioning', async () => {
  for (const env of [{ ...base, FARGA_URL: '' }, { ...base, FARGA_AUTH_TOKEN: undefined }, { ...base, FARGA_AUTH_TOKEN: '' }]) {
    const calls = [];
    assert.equal(await run(env, okFetch(calls), status('created'), () => {}), 0);
    assert.equal(calls.length, 0);
    assert.equal(await run(env, okFetch(calls), status('failed'), () => {}), 1);
  }
});

test('signal failures never change the exit code and never leak the token (HTTP error)', async () => {
  const { lines, log } = capture();
  const f = async () => ({ ok: false, status: 401 });
  assert.equal(await run(base, f, status('created'), log), 0);
  assert.match(lines.join('\n'), /401/);
  assert.ok(!lines.join('\n').includes('sekret-token-123'));
});

test('signal failures never change the exit code and never leak the token (network error carrying the token)', async () => {
  const { lines, log } = capture();
  const f = async () => { const e = new TypeError('fetch failed: Bearer sekret-token-123'); e.cause = { code: 'ECONNREFUSED', message: 'sekret-token-123' }; throw e; };
  assert.equal(await run(base, f, status('created'), log), 0);
  assert.equal(await run(base, f, status('failed'), log), 1);
  const out = lines.join('\n');
  assert.ok(!out.includes('sekret-token-123'));
  assert.match(out, /ECONNREFUSED|TypeError/);
});

test('uses a request timeout', async () => {
  const calls = [];
  await run(base, okFetch(calls), status('created'), () => {});
  assert.ok(calls[0].opts.signal instanceof AbortSignal);
});

test('runs main when invoked through a symlink (ConfigMap volumes are symlinks) — regression (#54)', () => {
  const real = join(dirname(fileURLToPath(import.meta.url)), 'farga-signal.mjs');
  const dir = mkdtempSync(join(tmpdir(), 'farga-signal-link-'));
  const link = join(dir, 'farga-signal.mjs');
  symlinkSync(real, link);
  const status = join(dir, 'result');
  // Provisioning FAILED + no Farga configured: main must run, say "skipped", and exit 1.
  writeFileSync(status, 'failed\n');
  let r = spawnSync(process.execPath, [link], { env: { PATH: process.env.PATH, STATUS_FILE: status }, encoding: 'utf8' });
  assert.equal(r.status, 1);
  assert.match(r.stdout, /farga signal: skipped/);
  // created -> exit 0, still prints (proves main ran rather than silently exiting 0)
  writeFileSync(status, 'created\n');
  r = spawnSync(process.execPath, [link], { env: { PATH: process.env.PATH, STATUS_FILE: status }, encoding: 'utf8' });
  assert.equal(r.status, 0);
  assert.match(r.stdout, /farga signal: skipped/);
});
