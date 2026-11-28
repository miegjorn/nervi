// Nèrvi stream-provision: best-effort Farga signal (#20 b).
//
// Runs as the main container of the nervi-stream-provision Job, after the
// "reconcile" init container has written its outcome to STATUS_FILE
// (created | updated | failed).
//
// Contract:
//  - The signal is BEST EFFORT. Whatever happens to it (not configured, HTTP
//    error, timeout, network error) never changes the exit code.
//  - Exit code reflects provisioning only: 0 for created/updated, 1 otherwise,
//    so the Job still fails (and retries) when the stream could not be reconciled.
//  - Skips silently when FARGA_URL or FARGA_AUTH_TOKEN is absent. No Gardian
//    call here: the token is the already-resolved farga_write secret, mounted
//    from a Kubernetes Secret.
//  - The token is never logged: only HTTP status codes / error names are printed.
//
// Env: FARGA_URL, FARGA_AUTH_TOKEN, FARGA_PROJECT (default "nervi"),
//      SIGNAL_SOURCE (default "nervi-stream-provision"), STREAM_NAME,
//      STATUS_FILE (default /status/result).
import { realpathSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';

const TIMEOUT_MS = 10_000;

export function buildSignal(result, env) {
  const stream = env.STREAM_NAME || 'OCCITAN';
  const what = result === 'created' || result === 'updated' ? result : 'FAILED';
  return {
    project: env.FARGA_PROJECT || 'nervi',
    content: `JetStream stream ${stream} ${what} by the nervi stream-provision Job`,
    source: env.SIGNAL_SOURCE || 'nervi-stream-provision',
  };
}

async function sendSignal(env, result, fetchImpl, log) {
  const base = env.FARGA_URL;
  const token = env.FARGA_AUTH_TOKEN;
  if (!base || !token) {
    log('farga signal: skipped (FARGA_URL or FARGA_AUTH_TOKEN not set)');
    return;
  }
  const signal = buildSignal(result, env);
  try {
    const res = await fetchImpl(`${base.replace(/\/+$/, '')}/signals`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${token}` },
      body: JSON.stringify({ project: signal.project, signals: [signal] }),
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    log(res.ok ? `farga signal: sent (HTTP ${res.status})` : `farga signal: not accepted (HTTP ${res.status})`);
  } catch (err) {
    // Name/code only — never err.message: it could embed request details.
    log(`farga signal: failed (${err?.cause?.code ?? err?.name ?? 'error'})`);
  }
}

/** Returns the process exit code. */
export async function run(env = process.env, fetchImpl = fetch, readStatus = (p) => readFile(p, 'utf8'), log = console.log) {
  let result = 'unknown';
  try {
    result = (await readStatus(env.STATUS_FILE || '/status/result')).trim();
  } catch {
    log('stream-provision: no status file; treating provisioning as failed');
  }
  await sendSignal(env, result, fetchImpl, log);
  return result === 'created' || result === 'updated' ? 0 : 1;
}

// Resolve symlinks before comparing: ConfigMap volumes are symlinks, which Node resolves for
// import.meta.url but not for process.argv[1] — without this the script silently did nothing (#54).
if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  process.exit(await run());
}
