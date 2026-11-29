// Run: node --test helm/nervi/files/issue-sync.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { dateStamp, toPayload, fetchOpenIssues, sync } from './issue-sync.mjs';

const issue = (n, extra = {}) => ({
  number: n, title: `t${n}`, body: `b${n}`, html_url: `https://github.com/o/r/issues/${n}`,
  labels: [{ name: 'bug' }, 'raw'], ...extra,
});
const json = (data, headers = {}) => ({ ok: true, status: 200, headers: { get: (k) => headers[k.toLowerCase()] ?? null }, json: async () => data, text: async () => JSON.stringify(data) });

test('dateStamp is UTC YYYYMMDD', () => {
  assert.equal(dateStamp(new Date('2026-11-28T23:59:59Z')), '20261128');
});

test('toPayload shapes { number, title, body, labels, url }', () => {
  assert.deepEqual(toPayload(issue(7)), { number: 7, title: 't7', body: 'b7', labels: ['bug', 'raw'], url: 'https://github.com/o/r/issues/7' });
  assert.equal(toPayload(issue(8, { body: null })).body, '');
});

test('fetchOpenIssues drops pull requests and follows pagination', async () => {
  const calls = [];
  const f = async (url, opts) => {
    calls.push({ url, auth: opts.headers.authorization });
    if (calls.length === 1) return json([issue(1), issue(2, { pull_request: {} })], { link: '<https://api.github.com/p2>; rel="next"' });
    return json([issue(3)]);
  };
  const got = await fetchOpenIssues('o/r', 'tok', f);
  assert.deepEqual(got.map((i) => i.number), [1, 3]);
  assert.match(calls[0].url, /\/repos\/o\/r\/issues\?state=open&per_page=100/);
  assert.equal(calls[1].url, 'https://api.github.com/p2');
  assert.equal(calls[0].auth, 'Bearer tok');
});

test('sync publishes each issue with qualifier data and dedup msg_id; isolates per-repo failures', async () => {
  const published = [];
  const f = async (url, opts) => {
    if (url.includes('api.github.com/repos/bad/')) return { ok: false, status: 404, headers: { get: () => null }, text: async () => 'nope' };
    if (url.includes('api.github.com')) return json([issue(5), issue(6)]);
    const body = JSON.parse(opts.body);
    published.push(body.params.arguments);
    return { ok: true, status: 200, headers: { get: () => null }, text: async () => `event: message\ndata: ${JSON.stringify({ result: { isError: false } })}\n\n` };
  };
  const res = await sync({
    token: 't', mcpUrl: 'http://mcp/mcp', stamp: '20261128',
    repositories: [{ repo: 'bad/x', subject: 'occitan.issues.bad' }, { repo: 'o/r', subject: 'occitan.issues.nervi' }],
  }, f);
  assert.deepEqual(published.map((p) => p.msg_id), ['issues-nervi-5-20261128', 'issues-nervi-6-20261128']);
  assert.ok(published.every((p) => p.qualifier === 'data' && p.subject === 'occitan.issues.nervi'));
  assert.deepEqual(published[0].payload, { number: 5, title: 't5', body: 'b5', labels: ['bug', 'raw'], url: 'https://github.com/o/r/issues/5' });
  assert.equal(res.failures.length, 1);
  assert.equal(res.failures[0].repo, 'bad/x');
  assert.equal(res.published, 2);
});

test('an MCP tool error counts as a failure for that issue', async () => {
  const f = async (url) => url.includes('api.github.com')
    ? json([issue(1)])
    : { ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify({ result: { isError: true, content: [{ text: 'Bus error: x' }] } }) };
  const res = await sync({ token: 't', mcpUrl: 'http://m', stamp: 's', repositories: [{ repo: 'o/r', subject: 'occitan.issues.nervi' }] }, f);
  assert.equal(res.published, 0);
  assert.equal(res.failures.length, 1);
});

test('without a token no Authorization header is sent (public repos, unauthenticated)', async () => {
  const seen = [];
  const f = async (url, opts) => { seen.push(opts.headers); return json([issue(1)]); };
  const got = await fetchOpenIssues('o/r', undefined, f);
  assert.deepEqual(got.map((i) => i.number), [1]);
  assert.equal('authorization' in seen[0], false);
  assert.equal(seen[0].accept, 'application/vnd.github+json');
  // empty string behaves like no token
  await fetchOpenIssues('o/r', '', f);
  assert.equal('authorization' in seen[1], false);
});

test('unauthenticated: a private repo 404 is isolated per repo and other repos still sync', async () => {
  const published = [];
  const f = async (url, opts) => {
    if (url.includes('api.github.com/repos/priv/')) return { ok: false, status: 404, headers: { get: () => null }, text: async () => 'Not Found' };
    if (url.includes('api.github.com')) return json([issue(9)]);
    published.push(JSON.parse(opts.body).params.arguments);
    return { ok: true, status: 200, headers: { get: () => null }, text: async () => JSON.stringify({ result: { isError: false } }) };
  };
  const res = await sync({ token: undefined, mcpUrl: 'http://m', stamp: 's', repositories: [{ repo: 'priv/x', subject: 'occitan.issues.priv' }, { repo: 'o/pub', subject: 'occitan.issues.pub' }] }, f);
  assert.equal(res.published, 1);
  assert.equal(res.failures.length, 1);
  assert.equal(res.failures[0].repo, 'priv/x');
  assert.equal(published[0].subject, 'occitan.issues.pub');
});

test('runs main when invoked through a symlink (ConfigMap volumes are symlinks) — regression for the main-module guard', () => {
  const real = join(dirname(fileURLToPath(import.meta.url)), 'issue-sync.mjs');
  const dir = mkdtempSync(join(tmpdir(), 'issue-sync-link-'));
  const link = join(dir, 'issue-sync.mjs');
  symlinkSync(real, link);
  // No env: main() must run and complain, i.e. exit 2 with a message — not silently exit 0.
  const r = spawnSync(process.execPath, [link], { env: { PATH: process.env.PATH }, encoding: 'utf8' });
  assert.equal(r.status, 2);
  assert.match(r.stderr, /NERVI_MCP_URL and REPOSITORIES are required/);
});
