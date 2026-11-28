// Nèrvi issue-sync (#23): publish open GitHub issues to occitan.issues.<repo> via nervi-mcp.
// Runs inside the nervi-mcp image (Node >= 18, built-in fetch); no dependencies.
//
// Env: NERVI_MCP_URL, REPOSITORIES (JSON: [{repo, subject}]) and optionally GITHUB_TOKEN.
// GITHUB_TOKEN is optional: public repos work unauthenticated (GitHub's REST limit is 60
// requests/hour per IP unauthenticated vs 5,000/hour with a token); a private repo then 404s,
// isolated to that repo. Prefer a READ-ONLY token when you have one.
// Dedup: Nats-Msg-Id = issues-nervi-<number>-<YYYYMMDD> (ADR-N-002) → re-runs the same
// day are no-ops at the broker. One failing repo/issue never aborts the others; the
// process exits non-zero if anything failed so the Job is visibly red.

export function dateStamp(d = new Date()) {
  return d.toISOString().slice(0, 10).replaceAll('-', '');
}

export function toPayload(issue) {
  return {
    number: issue.number,
    title: issue.title,
    body: issue.body ?? '',
    labels: (issue.labels ?? []).map((l) => (typeof l === 'string' ? l : l.name)),
    url: issue.html_url,
  };
}

/** All open issues (the issues endpoint also returns PRs — drop those), following Link pagination. */
export async function fetchOpenIssues(repo, token, fetchImpl = fetch) {
  let url = `https://api.github.com/repos/${repo}/issues?state=open&per_page=100`;
  const out = [];
  while (url) {
    const headers = { accept: 'application/vnd.github+json', 'user-agent': 'nervi-issue-sync' };
    if (token) headers.authorization = `Bearer ${token}`;
    const res = await fetchImpl(url, { headers });
    if (!res.ok) throw new Error(`GitHub ${res.status} for ${repo}: ${(await res.text()).slice(0, 200)}`);
    for (const i of await res.json()) if (!i.pull_request) out.push(i);
    url = /<([^>]+)>;\s*rel="next"/.exec(res.headers.get('link') ?? '')?.[1] ?? null;
  }
  return out;
}

async function publishIssue({ mcpUrl, subject, issue, stamp }, fetchImpl) {
  const res = await fetchImpl(mcpUrl, {
    method: 'POST',
    headers: { 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
    body: JSON.stringify({
      jsonrpc: '2.0', id: 1, method: 'tools/call',
      params: {
        name: 'nervi_publish',
        arguments: { subject, payload: toPayload(issue), qualifier: 'data', msg_id: `issues-nervi-${issue.number}-${stamp}` },
      },
    }),
  });
  if (!res.ok) throw new Error(`nervi-mcp HTTP ${res.status}`);
  // Streamable HTTP may answer as SSE ("data: {...}") or plain JSON.
  const text = await res.text();
  const line = text.split('\n').find((l) => l.startsWith('data: '));
  const msg = JSON.parse(line ? line.slice(6) : text);
  if (msg.error) throw new Error(`MCP error: ${msg.error.message ?? JSON.stringify(msg.error)}`);
  if (msg.result?.isError) throw new Error(msg.result.content?.[0]?.text ?? 'nervi_publish failed');
}

export async function sync({ token, mcpUrl, repositories, stamp }, fetchImpl = fetch) {
  let published = 0;
  const failures = [];
  for (const { repo, subject } of repositories) {
    let issues;
    try {
      issues = await fetchOpenIssues(repo, token, fetchImpl);
    } catch (err) {
      failures.push({ repo, error: String(err.message ?? err) });
      continue;
    }
    for (const issue of issues) {
      try {
        await publishIssue({ mcpUrl, subject, issue, stamp }, fetchImpl);
        published++;
      } catch (err) {
        failures.push({ repo, issue: issue.number, error: String(err.message ?? err) });
      }
    }
  }
  return { published, failures };
}

async function main() {
  const { GITHUB_TOKEN, NERVI_MCP_URL, REPOSITORIES } = process.env;
  if (!NERVI_MCP_URL || !REPOSITORIES) {
    console.error('NERVI_MCP_URL and REPOSITORIES are required');
    process.exit(2);
  }
  console.log(GITHUB_TOKEN ? 'issue-sync: using GITHUB_TOKEN' : 'issue-sync: no GITHUB_TOKEN, running unauthenticated (public repos only, 60 requests/hour)');
  const res = await sync({ token: GITHUB_TOKEN, mcpUrl: NERVI_MCP_URL, repositories: JSON.parse(REPOSITORIES), stamp: dateStamp() });
  console.log(JSON.stringify({ published: res.published, failures: res.failures.length }));
  for (const f of res.failures) console.error('FAILED', JSON.stringify(f));
  process.exit(res.failures.length ? 1 : 0);
}

import { realpathSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
// Resolve symlinks before comparing: Kubernetes mounts ConfigMap files as symlinks, and Node
// resolves them for import.meta.url but not for process.argv[1] (#54).
if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) await main();
