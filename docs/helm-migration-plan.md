# Migration plan: retire `deploy/`, make `helm/nervi` the canonical chart

> **STATUS: PROPOSAL — nothing here has been applied.**
>
> ## ⚠️ DO NOT DELETE `deploy/` YET
>
> `deploy/` is what the live cluster runs. Caissa's ArgoCD app
> (`Caissa/deploy/argocd/apps/nervi.yaml`) syncs `repoURL: miegjorn/nervi`,
> `targetRevision: main`, **`path: deploy`**, with `automated: {prune: true, selfHeal: true}`.
> Deleting or emptying `deploy/` on `main` while that app still points at it can make
> ArgoCD prune the running NATS and Nervi. Repoint the app first (steps below), and only
> then remove `deploy/`.

Decision (from the user): `helm/nervi` is the canonical chart; `deploy/` is retired.

## How this was produced, and what it could not check

- Compared by reading both charts' sources, plus the ArgoCD manifests and consumers in the
  sibling repos. Facts from the repos are stated as facts.
- **Not run: `helm template` / `helm lint`** (helm is not installed on the authoring
  machine and was deliberately not installed). Render both charts and diff them — step 2.
- **No cluster access.** Anything about live state (PVC size, live stream config, whether
  the ArgoCD app is actually syncing) is *inferred from git* and listed in step 0 as
  something to verify.
- One claim was tested directly: JetStream rejects `helm/nervi`'s default stream config
  (see 2.4). Tested on `nats-server v2.15.3` locally; confirm against the version in the cluster.

## 1. Inventory

Both charts are named `nervi`, both depend on the same subchart (`nats` 2.14.2, same
repository, identical `Chart.lock` digest), and ArgoCD's release name is the app name
(`nervi`) — so the NATS resources keep the same names (`nervi-nats` StatefulSet/Service)
under either chart.

### Only in `deploy/`

| Resource | Notes |
|---|---|
| ServiceAccount `nervi` | `helm/nervi` has none (pods use `default`). |
| Deployment `nervi` + Service `nervi` (`:8080`) | Hard-coded namespace `occitan-system`; label `app.kubernetes.io/name: nervi` only. |
| ConfigMap `nervi-occitan-stream-config` + Job `nervi-create-occitan-stream` | `nats stream add … --max-msgs 10000 --max-age 24h`, falls back to `stream info` (so it never *updates* an existing stream). `natsio/nats-box:0.14.5`. |
| `env:` map (`NATS_URL`, `PORT`) | Hard-codes `nats://nervi-nats.occitan-system…`. |

### Only in `helm/nervi`

| Resource | Notes |
|---|---|
| Deployment `nervi-mcp` + Service `nervi-mcp` | Different **names** from `deploy/`; selector adds `app.kubernetes.io/instance`. Probes, resources via `mcp.*`. |
| ConfigMap `nervi-stream-config` + Job `nervi-stream-provision` | JSON stream config, create-or-**update** (`stream update … -f`), post-install/post-upgrade hook, `nats-box:0.18.0`. Config: per-subject cap 1000, `discard_new_per_subject`, 7d age, 1 GiB, 1h dedup window. |
| `sre-watcher` SA + ClusterRole + ClusterRoleBinding + Deployment | Opt-in (`watcher.enabled`, default false). |
| `nervi-issue-sync` CronJob + ConfigMap | Only if PR #29 merges; opt-in. |
| Shared helpers (`nervi.labels`, `nervi.natsUrl`) | `NATS_URL` derives from `.Release.Namespace`, so it is correct under `occitan-system`. |

### Same in both

NATS subchart 2.14.2; image `ghcr.io/miegjorn/nervi-mcp:latest` with `imagePullPolicy: Always`;
port 8080; `imagePullSecrets: ghcr-creds`; file-backed JetStream with PVC; no cluster mode.

## 2. Differences that change live resources

### 2.1 Namespace
ArgoCD deploys to **`occitan-system`**. `helm/nervi`'s `values.yaml` header, the README and
`docs/architecture.md` say namespace `nervi`. The templates use `.Release.Namespace`, so
they follow the ArgoCD destination and work in `occitan-system`; the docs are what's wrong.
The `sre-watcher` ClusterRole is named `<namespace>-sre-watcher`.

### 2.2 The MCP Service is renamed — this would break consumers
`deploy/` exposes `Service nervi`; `helm/nervi` exposes `Service nervi-mcp`. Hard-coded
consumers of `http://nervi.occitan-system.svc.cluster.local:8080/mcp` (found by grep):

- `Caissa/deploy/charts/guilhem/templates/guilhem.yaml` (3 places)
- `Caissa/deploy/charts/component-agents/{values.yaml,templates/agents.yaml}`
- `Caissa/caissa-cli/src/commands/dispatch.rs` (`NERVI_MCP_URL` default)
- `Fondament/docs/intake-output-format.md`, `Fondament/scripts/test_lint_intake_output.py`

(`Caissa/caissa-core/src/config.rs` already defaults to `nervi-mcp.occitan-system…`, so the
Caissa codebase is itself inconsistent today.) After a naive repoint, ArgoCD would delete
`Service nervi` and all of those callers lose Nervi.

### 2.3 NATS StatefulSet and persistent data
Same names, so ArgoCD **updates in place** rather than recreate — but the values differ:

| Setting | `deploy/values.yaml` | `helm/nervi/values.yaml` |
|---|---|---|
| JetStream PVC size | **10Gi** | **1Gi** |
| `fileStore.dir` | `/data` | subchart default |
| nats-box (`natsBox`) | subchart default (enabled → a nats-box Deployment likely exists live) | `enabled: false` |
| extra ports (leafnodes/ws/mqtt/cluster/gateway/monitor/profiling) | subchart defaults | all disabled on the Service |

- **PVC size**: `volumeClaimTemplates` of a StatefulSet are immutable. Syncing 1Gi over a
  live 10Gi should *fail* (a refused update), not shrink data — but the usual "fix" for a
  failed StatefulSet sync (delete/replace it) is exactly where data could be lost if the PVC
  retention policy or a `Replace=true` sync option is in play. **Set `helm/nervi` to 10Gi
  (matching live) before the cutover; never resolve this by deleting the StatefulSet.**
- Changing any NATS config value rolls the NATS pod (brief outage; JetStream data stays on
  the PVC as long as the StatefulSet and its PVC are not deleted).
- Verify the real values (e.g. `kubectl get sts nervi-nats -o yaml`), since the Argo `helm:`
  block only uses `values.yaml` and nothing else overrides it in git.

### 2.4 The stream: `helm/nervi`'s default config is invalid
`helm/nervi/values.yaml` sets `discard: old` **and** `discardNewPerSubject: true`. JetStream
refuses that combination. Reproduced locally (nats-server v2.15.3, `streams.add`):

```
discard=old, discard_new_per_subject=true  ->  "discard new per subject requires discard new policy to be set"
discard=new, discard_new_per_subject=true  ->  OK
```

So `nervi-stream-provision` would fail (`backoffLimit: 3`) on the first sync under
`helm/nervi`, and since it is a PostSync hook the Argo sync would be reported as failed.
This is also plausible history for #20 / the 2026-07-01 missing-stream incident. **Needs a
decision before cutover**, because both fixes change behavior:

- `discard: new` — matches the comment's stated intent (a flooded subject is rejected rather
  than evicting old messages), but also means a stream that hits `maxBytes` (1 GiB) *rejects
  all publishes* until messages age out (7d).
- `discardNewPerSubject: false` — drops the per-subject back-pressure; oldest messages are
  evicted instead.

Also: the live stream (created by the `deploy/` Job, maybe hand-edited — see #20) has
`max_msgs: 10000`, `max_age: 24h`, no byte cap. The `helm/nervi` Job does `stream update`,
so the cutover **changes live stream limits** (age 24h→7d, adds caps and a dedup window).
`stream update` keeps existing messages. Review the new limits deliberately.

### 2.5 Image tag convention
Both charts use `latest` + `imagePullPolicy: Always`. `deploy/values.yaml` says "CI writes
`sha-<sha>` here on every main push" — **that is not true**: nervi's CI only *pushes* tags
`latest` and `sha-<short>` to ghcr and writes `imageTag` into no file (grepped nervi's
workflow; no Caissa workflow writes a nervi tag either). Nothing needs to move with the
cutover for CI, but note the consequence: with `latest`, a new image changes no manifest, so
**ArgoCD never rolls the pod**; a fix lands only when the pod restarts. (E.g. the #26 fix,
PR #27, is not live until someone restarts `nervi`.) Decide whether to pin
`mcp.image.tag` to `sha-…` (CI/image-updater step) as part of, or after, the cutover.

### 2.6 ArgoCD project may not even allow this repo
`Caissa/deploy/argocd/project.yaml` (AppProject `occitan`) lists `sourceRepos`: Caissa,
Fondament, ingress-nginx — **not `https://github.com/miegjorn/nervi`**, yet
`apps/nervi.yaml` uses `project: occitan`. Either the live project differs from git, the
app is not syncing today, or it is not managed from this manifest. Find out before relying
on the "ArgoCD rolls it" assumption (step 0).

### 2.7 Exactly what `prune: true` deletes on a naive repoint
Resources present under `deploy/`, absent under `helm/nervi` → **deleted**:

1. `Deployment nervi`, `Service nervi`, `ServiceAccount nervi` — **customer-visible outage** (2.2).
2. `ConfigMap nervi-occitan-stream-config` (and the old stream Job if still present) — harmless.
3. The nats-box Deployment, if the subchart default created one — harmless, but you lose the debug pod.

Created: `Deployment/Service nervi-mcp`, `nervi-stream-config`, `nervi-stream-provision`
(failing, per 2.4). **Updated in place:** NATS StatefulSet/Service/ConfigMap (rolling the
NATS pod; PVC at risk only via the 1Gi/10Gi mismatch above). Nothing here *recreates* NATS
if the names match, but a failed/forced StatefulSet sync is where NATS data could be lost.

## 3. Cutover plan

### Step 0 — verify live state (needs cluster access; read-only)
- `argocd app get nervi` (is it syncing? which AppProject? sync status/errors); diff the live
  AppProject against git (2.6).
- `kubectl -n occitan-system get sts nervi-nats -o yaml` (PVC size, retention policy, config)
  and `get pvc`; `get deploy,svc,sa,cm,job -l app.kubernetes.io/name=nervi`.
- `nats stream info OCCITAN` and **take a JetStream backup** (`nats stream backup OCCITAN <dir>`)
  before touching anything.
- Note the running image digest (`kubectl get pod -o jsonpath='{..imageID}'`).

### Step 1 — make `helm/nervi` safe to take over (PR in nervi; no live effect)
1. NATS: set `nats.config.jetstream.fileStore.pvc.size: 10Gi` (+ `dir: /data`) to match live;
   decide on `natsBox` (keep it enabled if people use it).
2. Stream: resolve 2.4 (valid `discard`/`discardNewPerSubject` combination, and reviewed limits).
3. Service name: keep consumers working — add `Service nervi` (alias selecting the
   `nervi-mcp` pods, or rename the Service) in `helm/nervi`; keep it until every consumer
   in 2.2 is repointed to `nervi-mcp`.
4. Fix the namespace in the README/architecture/values header; keep the `nervi.natsUrl` helper.
5. Image tag decision (2.5).

### Step 2 — render both and diff (no cluster; needs helm — **not run here**)
```sh
helm dependency build deploy && helm dependency build helm/nervi
helm template nervi deploy      -n occitan-system > /tmp/old.yaml
helm template nervi helm/nervi  -n occitan-system > /tmp/new.yaml
diff <(yq 'sort_keys(..)' /tmp/old.yaml) <(yq 'sort_keys(..)' /tmp/new.yaml)   # or: dyff between
```
Best check, once Step 0 confirms the app is healthy: `argocd app diff nervi --local helm/nervi`
(compares the proposed manifests to **live**; read-only). Acceptance: the only deletions are
the items in 2.7 (1 and 2), the NATS diff is limited to what you intend, and the NATS PVC
spec is unchanged.

### Step 3 — make the cutover non-destructive (PR in Caissa; changes Argo config)
In `apps/nervi.yaml`: set `syncPolicy.automated.prune: false` (and consider
`selfHeal: false`) for the duration. Optionally disable auto-sync entirely so the first sync
is manual.

### Step 4 — repoint
Change `path: deploy` → `path: helm/nervi` in `Caissa/deploy/argocd/apps/nervi.yaml`
(drop/adjust `valueFiles` — `helm/nervi` uses `values.yaml` by default). Then:
`argocd app sync nervi --dry-run`, review, `argocd app sync nervi`. Verify:
NATS pod status and restarts; `nats stream info OCCITAN` (messages intact, intended limits);
`nervi-mcp` and `nervi` Services reachable; a `nervi_publish` / `nervi_subscribe` round trip;
Guilhem dispatch works.

### Step 5 — clean up
- Repoint all consumers in 2.2 to `nervi-mcp` (separate PRs in Caissa/Fondament).
- With `prune: false` the old `Deployment/Service/SA nervi` stay running and harmless;
  remove the old objects once nothing calls them, then re-enable `prune: true`.
- Then — and only then — delete `deploy/` (and the `deploy/` line in `.dockerignore`) in nervi.

### Rollback
- Before step 4 completes: revert the Caissa PR (`path: deploy`); Argo re-syncs the old
  chart. With `prune: false`, the old Deployment/Service were never deleted, so there is no
  gap.
- NATS data lives on the PVC. Do not delete the StatefulSet or PVC. If the StatefulSet
  sync fails on the immutable PVC template, stop and fix the *values* (10Gi), don't
  force-replace.
- Stream: restore limits with `nats stream edit` to the values recorded in step 0, or
  restore from the step-0 backup.
- If the NATS pod rolls badly, `argocd app rollback nervi` (or revert the git change) —
  the on-disk JetStream state is unaffected by config-only changes.

## 4. Open decisions

1. Stream policy (2.4): `discard: new` vs dropping per-subject back-pressure; are the new limits wanted?
2. Service name (2.2): permanent alias `nervi`, or migrate every consumer to `nervi-mcp`?
3. Image tag (2.5): keep `latest` (manual restarts) or pin `sha-…` with an automated bump?
4. Is `miegjorn/nervi` actually permitted by the live AppProject (2.6)?
5. Keep the nats-box (2.3)?
