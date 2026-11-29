# Runbook: backup and restore

**Reference:** ADR-0024, ADR-0021, spec §14, §12.2.

## The artifact

A backup is three files sharing a `<name>` stem:

| File | Contents | Encrypted? |
|---|---|---|
| `<name>.snap` | ADR-0022 snapshot format: header, length-prefixed records, sha256 trailer | Optionally, AES-256-GCM |
| `<name>.manifest.json` | cluster id, recovery epoch, node id, revision, last applied, membership, record counts, sha256 of the **plaintext** `.snap`, creation time | Never |
| `<name>.manifest.sig` | Ed25519 signature over the exact manifest bytes | Never |

The manifest stays in the clear on purpose: it has to be readable to decide whether a restore
is even worth attempting. The signature protects its integrity. The snapshot digest covers
plaintext. Verification of an encrypted backup requires its decryption key.

## Taking a backup

```
config-server backup \
  --data-dir /var/lib/retcd \
  --out /var/backups/retcd \
  --name nightly-2026-09-18 \
  --signing-key /etc/retcd/backup-signing.key \
  --encryption-key /etc/retcd/backup.key
```

- The data directory must **not** be in use by a running node. Stop the node, or back up a
  replica that is already stopped.
- `--name` defaults to `backup-<unix-millis>`.
- The keys default to `[backup] signing_key_file` / `encryption_key_file` in the config file;
  the flags override them.
- The `.snap` is built **fresh** from a consistent view, not copied from whatever Raft snapshot
  happens to be on disk. A backup runs on its own schedule, independent of snapshot policy.

Watch `retcd_backup_age_seconds` to confirm the schedule is running.

> As of M5 nothing populates `retcd_backup_age_seconds` — the daemon leaves it unset and the
> series is omitted rather than exported as zero. Until it is wired, alert on backup job exit
> status instead. See [alerts.md](alerts.md).

## Taking a backup while the voters are running

```
config-server backup-online \
  --endpoint voter1.example:2380 \
  --cluster-id <control-cluster-id> \
  --node-id 1 \
  --ca-cert /etc/retcd/control-ca.pem \
  --client-cert /etc/retcd/backup-admin.pem \
  --client-key /etc/retcd/backup-admin.key \
  --out /var/backups/retcd \
  --name nightly-2026-09-18
```

Use the current leader's client address and an mTLS client authorized for the backup admin RPC.
The control cluster and voter IDs pin the TLS identity on that connection. The
serving leader uses its configured `[backup]` signing and optional encryption keys. Create the
output directory on that voter and make it writable by the daemon. The three
files stay on the server that handles the request. The command returns their paths and
the source revision as JSON. Copy the triple for independent `verify-backup` verification.

The command sends one admin request, with a default deadline of 30 seconds. Set
`--timeout-secs` for a larger control store.
After an ambiguous timeout, inspect the named destination for a complete and verifiable
triple before retrying. This command captures control records. Capture service data separately
at the corresponding application cut when the recovery procedure requires it.

## Verifying a backup (do this daily)

```
config-server verify-backup \
  --from /var/backups/retcd \
  --name nightly-2026-09-18 \
  --trust-key /etc/retcd/backup-verify.pub \
  --encryption-key /etc/retcd/backup.key
```

The command first checks the manifest signature against `--trust-key`, then decrypts the snapshot
if required and checks its plaintext SHA-256. It reads the snapshot using the restore decoder,
checks the records and trailer, and compares the format, source cluster and epoch, applied
log position, revision, and record counts with the signed manifest.

`--trust-key` is **required**. There is no implicit trust store; an unverified backup is not a
backup.

Failures report stable reason strings. `checksum_unverified` means an encrypted snapshot needs
its key. `snapshot_invalid` means its contents cannot be read by this build.
`snapshot_manifest_mismatch` means the signed manifest and the snapshot disagree.
Signature and decryption failures retain their existing reasons.

An unverified backup discovered during a real outage is worse than no backup, because you will
spend the outage discovering it. Run this unattended, nightly.

## Restoring

Restoring always mints a **new cluster identity**. This is not a convenience; it is what makes
"two writable authorities cannot exist" (spec §19.11) true structurally. The peer plane already
refuses any RPC whose cluster id does not match, so once the identity is guaranteed to differ,
the old cluster and the restored one physically cannot exchange a log entry — with no
restore-specific code anywhere in the engine.

### Step-by-step (spec §14)

**1. Declare recovery mode. Block client traffic.**
Operational. Restore itself runs offline and opens no listener. Announce it; §14 step 10 will
ask who ran it.

**2. Stop and fence the old members.**
Operational. Do *not* use `RemoveMember`/`retired_nodes` here — the old cluster is not losing a
node, it is being superseded.

**3. Select and verify the backup.**
`verify-backup`, above. Pick the newest artifact that passes, not the newest artifact.

**4. Mint the new identity.**
A new cluster id (32 lowercase hex), a recovery epoch strictly greater than the source's, fresh
node ids, fresh data directories, fresh credentials, and a **new** ADR-0011 bootstrap manifest
for the new cluster. The refusal matrix enforces the id and epoch rules; the rest is yours.

**5. Restore.**

```
config-server restore \
  --from /var/backups/retcd \
  --name nightly-2026-09-18 \
  --data-dir /var/lib/retcd-new \
  --cluster-id <32 hex> \
  --recovery-epoch <n> \
  --node-id 1 \
  --manifest /etc/retcd/new-bootstrap.toml \
  --trust-key /etc/retcd/backup-verify.pub \
  --encryption-key /etc/retcd/backup.key
```

`--manifest-sig` and `--manifest-key` default to `<manifest>.sig` and `<manifest>.pub`; name
them only if they live elsewhere. `--data-dir` must not exist, or must be empty.

Repeat per node, with that node's `--node-id` and directory.

**6. Validate.**
Restore repeats the offline verification before it opens the destination. After restore, read
back keys with known values as a deployment-specific check. This artifact covers the rEtcd
configuration state machine. Workspace files, sandbox sessions, and saved Gateway operation
results require a separate application data artifact.

**7. Cut over DNS/endpoints, audited.**
Operational.

**8. Revoke the old identities before accepting writes.**
Operationally, "do not put the old cluster's certificates back into service." Automated
revocation is M6 (ADR-0028). Missing this step is structurally harmless — the new cluster id
binding already rejects the old nodes — but do it anyway.

**9. Tell clients to discard page tokens and relist before restarting watches.**
Restore sets `compact_revision = revision`, so a watch resuming below it gets
`RevisionCompacted` rather than a partial replay. Relisting is still required: storage does not
fence a cursor at the restored revision (served since 2026-10-10, ADR-0020), nor one above it.
Restore does not promise watch continuity.

A client that resumes a watch with the history its last watch reported is refused by the
restored cluster with `INVALID_ARGUMENT` and the metadata `retcd-relist: history` (#37,
ADR-0024). That client relists on its own. Clients that do not send a history, older ones
included, are not checked, and a cursor taken from `List` has no history until its first watch
answers; tell those clients to relist.

**10. Record RPO, RTO, revision, operator, reviewer.**

## What the restored store looks like

- `kv`, `events` and `dedup` are populated from the `.snap`.
- `cluster_revision` is **preserved** — clients see revision numbers continue, even though the
  cluster identity changed.
- `compact_revision = revision`. No retained history.
- `membership` is the **new** manifest's voter set, not the backed-up one. Formation then
  proceeds normally with `--form` against the new manifest, against an already-populated store.
- `/health` reports `restored_from: { cluster_id, recovery_epoch, revision }` — the **source**
  identity, kept for audit, for the life of that directory. Nothing in the engine ever compares
  it against a live peer; doing so would reintroduce the coupling the new identity exists to
  break.

## RPO and RTO

Spec §12.2's 60-minute figures are **provisional and not measured here**. Any number rEtcd
publishes is a timestamped dev-host measurement (`docs/evidence/`, M6), never a production
claim. Measure your own, on your own hardware, with your own data size.

## Restore a signed control backup paired with SBX data

Use this procedure for a verified archive of a dedicated SBX pilot database with one
partition and three regular data members. A regular control restore keeps the old
rDB formation and partition records. A fresh data import refuses that old formation.

Use the same signed control artifact and a paired version 2 data archive for each
target voter. Independently validate the data archive with the Gateway archive checker.
A trusted recovery operator records these fields together and supplies the SHA-256 of
the exact pair document independently of the backup location.

| Pair fields | What the recovery operator records |
| --- | --- |
| `format` | `1` |
| `control_cluster_id`, `control_recovery_epoch`, `control_revision`, `control_snapshot_sha256` | Source values from the verified signed control manifest |
| `control_voters` | Sorted source voter IDs from the signed snapshot |
| `data_archive_sha256` | SHA-256 of the verified data archive |
| `data_instance`, `data_partition`, `data_generation`, `data_durable_sequence` | The data archive's source instance, partition 1, generation and confirmed durable sequence |
| `data_members` | `[1, 2, 3]`, independently observed as regular at the cut |
| `destination_control_cluster_id`, `destination_control_recovery_epoch`, `destination_control_voters` | The new control identity, higher epoch and three sorted fresh voter IDs from the signed destination bootstrap manifest |

The data archive must carry `source_control_cluster_id` and `source_instance` and
match the position above. Keep signing private keys and credentials separate from
the bundle. A signed RBAC policy document remains a separate deployment artifact
under ADR-0027. Supply its trusted policy and fresh credentials when starting the
replacement control service. Settings stored as ordinary KV records stay in the
restored store byte for byte.

Build the offline rDB operator tool with the same checkout used for the restore.

```bash
cargo build --locked -p rdb-api --example rdb_restore_control
target/debug/examples/rdb_restore_control \
  --from /var/backups/retcd --name maintenance-cut \
  --trust-key /etc/retcd/backup-verify.pub \
  --data-archive /var/backups/sbx/data.json \
  --pair-manifest /var/backups/sbx/pair.json --pair-sha256 "$TRUSTED_PAIR_SHA256" \
  --data-dir /var/lib/retcd-new/voter-101 \
  --cluster-id "$NEW_CLUSTER_ID" --recovery-epoch "$NEW_EPOCH" --node-id 101 \
  --manifest /etc/retcd/new-bootstrap.toml
```

Repeat for each voter using an absent target directory under a private existing
parent. Use `--encryption-key` for an encrypted backup. Data archives default to a
256 MiB file limit. For the verified larger-checkout profile, pass
`--large-workspace-archive` to allow up to 512 MiB and use the same profile on the
Gateway's archive checker and importer. Check the exact cut size first. Two
substantially different workspace revisions and retained output can exceed the
larger limit. Restore reports the archive's measured bytes and the applied limit.
A mismatch in source
identity, position, data digest, current membership or intended destination fails
before creating the directory. Unknown reserved rDB control records also cause
refusal. The command omits the recognized old rDB authority records and starts the
new control command deduplication table empty. Clients reconnect with fresh request
identities and relist before resuming watches.

A new control identity and new data instance isolate the replacement from the old
deployment. An offline artifact cannot stop or revoke an old deployment. Before
enabling traffic to the replacement, remove the source from ingress, shut down or
fence its data and control processes, and isolate or revoke its credentials and
endpoints. Keep replacement ingress closed while the data import declares a fresh
rDB instance in the replacement control cluster. Verify the settings, exact
archived sandbox data and saved operation responses, and all three regular data
replicas' durable positions before switching traffic.
