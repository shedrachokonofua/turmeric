# turmeric chart

Deploys the turmeric ingest, worker and API roles plus its NATS JetStream
subchart. The image must be a digest; the chart renders no `Secret`, CNPG
`Cluster` or other database resource.

## Required values

- `image.repository` and `image.digest`: an untagged repository and `sha256:`
  digest. Set `image.pullSecrets` when pulling from a private registry.
- `control.existingSecret`: a Secret with the key `TURMERIC_DATABASE_URL`.
- `objectStorage.existingSecret`: a Secret with `access-key-id` and
  `secret-access-key`.
- `secrets.name`: a Secret with the ClickHouse writer password and replay KEKs.
- `projectReaders.existingSecret`: a Secret holding `credentials.json`, the
  `version: 2` ClickHouse reader document mounted by the API role.
- `turmeric.nats.existingSecret`: a Secret with one NATS connection URL per
  role. The keys default to `ingest-url`, `worker-url` and `api-url` under
  `turmeric.nats.keys`.
- `config.clickhouse.url`, `objectStorage.endpoint` and
  `objectStorage.bucket`.

CI publishes this chart as an OCI artifact (`0.1.0-g<commit-sha>`) to the
project's container registry on `main`. See `values.yaml` for the complete
list and `values-example.yaml` for a renderable example.

## OIDC browser SSO & Bearer JWT issuers

- `oidc.existingSecret`: optional Secret injected into the `api` container via
  `envFrom` for OIDC PKCE browser SSO (`/auth/login`, `/auth/callback`). Leave
  empty when using API tokens only.
- `config.api.jwtIssuers`: optional list rendered as `[[api.jwt_issuers]]`
  blocks in `turmeric.toml` for asymmetric OIDC (`kind: oidc_user`) and
  workload (`kind: workload`) Bearer JWT verification. Each entry requires
  `issuer`, `audience`, and `kind`, and supports `clients`,
  `catalogServiceAccounts`, `orgs`, `defaultRole`, `defaultScopes`, and
  per-agent `agentGrants`.

## NATS connection URLs

Each runtime role receives its own `TURMERIC_NATS_URL` from the
aether-owned Secret named by `turmeric.nats.existingSecret`. The URL may carry
that role's credentials: the role parses the userinfo into NATS client
authentication (`user:password`, or a lone token) and logs only the
credential-free endpoint. The chart creates no credential Secret and has no
password default. It never renders the Secret URL or reference into either
ConfigMap; both keep only the nonsecret in-chart service URL as a
rolling-upgrade fallback. The migration Job does not connect to NATS and
receives no `TURMERIC_NATS_URL`.

`turmeric.nats.url` is no longer accepted. A values file that still sets it
fails with a message naming the Secret cutover. To upgrade, move the
credential-bearing URL out of values and create the Secret the chart
references:

```sh
kubectl create secret generic turmeric-nats \
  --from-literal=ingest-url='nats://ingest:<password>@<nats-host>:4222' \
  --from-literal=worker-url='nats://worker:<password>@<nats-host>:4222' \
  --from-literal=api-url='nats://api:<password>@<nats-host>:4222'
```

Set `turmeric.nats.existingSecret` and, when the keys differ,
`turmeric.nats.keys.ingest`, `.worker` and `.api`. Missing references fail
rendering with the value name.

A pre-upgrade pod that restarts before its replacement re-reads the shared
ConfigMap, and the chart cannot see which broker the previous release used.
Set `turmeric.nats.cutover` to `in-chart` when that release used the in-chart
service (an unset `turmeric.nats.url`). Set it to `external`, with
`turmeric.nats.cutoverUrl` naming that broker's credential-free URL, when the
previous release published elsewhere: rendering fails without the URL, because
a restarted old ingest pod would otherwise publish to the in-chart cluster
while old workers still consume the external one, and the accepted batches
would expire unread. New pods ignore the fallback and use the Secret. Remove
`cutoverUrl` in a later upgrade once no old pods remain, and set `cutover`
back to `in-chart` when the in-chart service is the broker again. If the old
broker requires credentials, the nonsecret fallback cannot carry them; stop
those old replicas before the cutover.

### Ingest stream size limit

`turmeric.nats.maxBytes` (default `3221225472`, 3 GiB) is the byte limit of
each `TURMERIC_INGEST` stream copy. At the limit NATS removes the oldest
batches and keeps accepting new ones, even if no consumer processed them yet.
NATS reserves `maxBytes` times `turmeric.nats.streamReplicas` bytes. Each NATS
server that holds a copy needs `maxBytes` of free JetStream storage. Each role
refuses to start if the product is 12 GiB (the account quota) or more. Keep
`maxBytes` above one day of ingest traffic. See `docs/spec.md`, "NATS
JetStream", for the reason and the other risks. `TURMERIC_NATS_MAX_BYTES`
overrides the rendered value.

### NATS TLS / mTLS client certificates

Set `turmeric.nats.tls.secrets.ingest`, `.worker`, and `.api` to per-role
Kubernetes Secrets (for example cert-manager `StepIssuer` Secrets) to mount
client certificates at `/etc/turmeric/nats-tls` and export
`TURMERIC_NATS_CA_FILE`, `TURMERIC_NATS_CLIENT_CERT_FILE`, and
`TURMERIC_NATS_CLIENT_KEY_FILE`. Key names default to `ca.crt`, `tls.crt`, and
`tls.key` (`turmeric.nats.tls.caKey`, `.certKey`, `.keyKey`). Leaving a role's
secret name empty omits both the mount and those environment variables.

The URL Secret wiring transports connection credentials only; the production
deployment still owns the Turmeric-only NATS account, OpenBao credential
provisioning, broker TLS configuration, and the Cilium network boundary (spec
§8.2 and §19).

## API availability

With `turmeric.api.replicas` above 1, the API pods of one revision are spread
evenly over the nodes (`kubernetes.io/hostname`, `maxSkew: 1`,
`DoNotSchedule`), so two replicas need two nodes. The `<release>-turmeric-api`
PodDisruptionBudget keeps at least one API pod available during a node drain. A
pod that has no eligible node stays Pending. With one replica the chart renders
neither.

## Migrations

The `pre-install,pre-upgrade` hook Job `<release>-turmeric-migrate` runs
`turmeric migrate`. It applies the embedded Postgres control-plane migrations
and then the ClickHouse migrations, holding the cross-process Postgres
advisory lock for both. Concurrent migrators wait instead of interleaving
DDL.

While Postgres is not reachable (refused connection, TCP reset, bad
`SSLRequest` reply or timeout), `turmeric migrate` retries its first connection
every 2 seconds and gives up 60 seconds after the first attempt. A failed
schema change is not retried.

ClickHouse migrations after `010_identity.sql` must not contain `DROP VIEW` or
`DROP TABLE`; the migrator's unit test rejects them. Change a `TO`-table
materialized view with:

```sql
ALTER TABLE turmeric.<view> MODIFY QUERY <select>;
```

That is atomic for writers: rows inserted while it runs still reach the view's
target table.

`013_replay_distinct.sql` adds `distinct_id` to `turmeric.replay_index`. A
worker built before that column drops the field when it deserializes the
index message and stores the column default, and its insert is acknowledged,
so the value is gone. Roll the worker to the new release before ingest, so
no new ingest publishes an index a previous-version worker consumes.

### Upgrading with a non-atomic migration

A migration that cannot be atomic (a destructive table change or an online
backfill) still needs writers stopped. `ingest` only writes to NATS; the
`worker` is the ClickHouse writer, so pause it:

```sh
kubectl scale deployment/<release>-turmeric-worker --replicas=0
kubectl rollout status deployment/<release>-turmeric-worker
kubectl wait --for=delete pod \
  -l app.kubernetes.io/instance=<release>,app.kubernetes.io/component=worker
helm upgrade --install <release> deploy/helm/turmeric -f <values>
```

`rollout status` reports success once the Deployment's replica counters are
zero, which excludes pods that are still terminating. A terminating worker
keeps finishing the ClickHouse insert it already pulled, so the migration must
not start until `kubectl wait` reports every selected worker pod deleted.

The upgrade runs the hook Job before it updates the Deployments, so the
migration then sees no writer. Helm restores `turmeric.worker.replicas` from
the values; verify the rollout:

```sh
kubectl rollout status deployment/<release>-turmeric-worker
```

Do not scale the worker back up between the commands above: the old revision
must not write while the hook runs.

### Cutover of an incompatible restricted-reader revision

This chart publishes artifacts only. aether owns the cluster objects and the
Secret `projectReaders.existingSecret` mounts as the reader document; writing
the local manifest file does not update that mount.

The mounted document is one Secret and a reader accepts only its own
`schema_revision`, so old and new API and runner replicas cannot serve one
revision at the same time. Restricted reads fail closed through the transition
by design; do not expect a rolling Deployment to keep them available.

1. Drain. The runner is embedded in the API Deployment; this chart creates no
   runner Deployment. Scale every API replica that mounts the Secret to zero
   and wait until its pods are gone, not merely until the replica counters
   read zero: a terminating API pod keeps serving the read it already started.

   ```sh
   kubectl scale deployment/<release>-turmeric-api --replicas=0
   kubectl rollout status deployment/<release>-turmeric-api
   kubectl wait --for=delete pod \
     -l app.kubernetes.io/instance=<release>,app.kubernetes.io/component=api
   ```

2. Withdraw. Run
   `turmeric bootstrap clickhouse-sync --withdraw-stale --manifest PATH`.
   It unpublishes the surfaces this provisioner no longer builds and writes
   that withdrawal; it provisions nothing and deletes nothing.
3. Publish the withdrawal. Copy the resulting `PATH` document into the
   aether-owned Secret named by `projectReaders.existingSecret`.
4. Prune. Only after the Secret carries the withdrawal, run
   `turmeric bootstrap clickhouse-sync --prune --manifest PATH`. It deletes
   the withdrawn native objects and frees their capacity slots. Pruning before
   the publication would delete a surface the mounted document still serves.
5. Provision. Run a routine
   `turmeric bootstrap clickhouse-sync --manifest PATH`. It publishes only
   ready descriptors. Confirm the native counts stay within the eight surfaces
   per project and sixty-four overall.
6. Publish the new document to the same Secret, then resume the replicas.
   New serving starts only after the native surfaces are ready and the mount
   carries the matching revision.
7. Verify one restricted read per authority through the mounted credential. A
   failure means the mount and the native revision disagree; do not roll the
   Secret back to a revision whose surfaces were pruned.
