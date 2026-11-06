# turmeric chart

Deploys the turmeric ingest, worker and API roles plus its NATS JetStream
subchart. The image must be a digest; the chart renders no `Secret`, CNPG
`Cluster` or other database resource.

## Required values

- `image.repository` and `image.digest`: an untagged repository and `sha256:`
  digest.
- `control.existingSecret`: a Secret with the key `TURMERIC_DATABASE_URL`.
- `objectStorage.existingSecret`: a Secret with `access-key-id` and
  `secret-access-key`.
- `secrets.name`: a Secret with the ClickHouse writer password and replay KEKs.
- `config.clickhouse.url`, `objectStorage.endpoint` and
  `objectStorage.bucket`.

See `values.yaml` for the complete list and `values-example.yaml` for a
renderable example.

## Migrations

The `pre-install,pre-upgrade` hook Job `<release>-turmeric-migrate` runs
`turmeric migrate`. It applies the embedded Postgres control-plane migrations
and then the ClickHouse migrations, holding the cross-process Postgres
advisory lock for both. Concurrent migrators wait instead of interleaving
DDL.

ClickHouse migrations after `010_identity.sql` must not contain `DROP VIEW` or
`DROP TABLE`; the migrator's unit test rejects them. Change a `TO`-table
materialized view with:

```sql
ALTER TABLE turmeric.<view> MODIFY QUERY <select>;
```

That is atomic for writers: rows inserted while it runs still reach the view's
target table.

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
