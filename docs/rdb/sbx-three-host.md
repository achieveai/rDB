# Run the Sandbox pilot on three Linux machines

Use three separate machines with synchronized clocks and persistent local disks.
Each runs a control voter and a Sandbox Gateway. The Gateway embeds that
machine's rDB replica. The three replicas hold one partition. Its owner can move.

| Machine | Control peer | Control client | rDB data peer |
| --- | --- | --- | --- |
| 1 | `192.0.2.11:7001` | `192.0.2.11:7002` | `192.0.2.11:7101` |
| 2 | `192.0.2.12:7001` | `192.0.2.12:7002` | `192.0.2.12:7101` |
| 3 | `192.0.2.13:7001` | `192.0.2.13:7002` | `192.0.2.13:7101` |

Replace these example IPs with private addresses. Allow control peer traffic
between voters, control client traffic from the Gateway and operator machines,
and data peer traffic between Gateways and from the operator machine. Use mutual
TLS on those connections. The Gateway's private forwarding listener and its
authenticated HTTP ingress use separate addresses.

## Build and provision

Use the rDB commit in the Gateway's Cargo manifests and lockfiles. The
three-machine pilot used
[`89895c79`](https://github.com/achieveai/rDB/commit/89895c79d423b792d0846b243ae7ba21dd0978e9).
Use the same Gateway build and rDB pin on all three machines.
Build these tools from that rDB checkout. [Build prerequisites](embed.md#1-what-you-need)

```sh
cargo build --locked -p config-server --bin config-server
cargo build --locked -p rdb-api --example rdb_node --example rdb_dev --example rdb_restore_control
```

Use `target/debug/config-server` on each voter and the tools under
`target/debug/examples/` on the operator machine. The examples below assume
the binaries are on `PATH`.

On a trusted operator machine, run this once in a new private directory.
This gives an isolated pilot its own development CA and a signed bootstrap
manifest. For a managed deployment, use your own CA with the same certificate
identities. [Control TLS identities](../ADRs/rdb/0024-tls-to-the-control-store.md)

```bash
umask 077
RDB_IPS=(192.0.2.11 192.0.2.12 192.0.2.13)
RDB_CLUSTER_ID=$(openssl rand -hex 16)
RDB_VOTERS="1=${RDB_IPS[0]},2=${RDB_IPS[1]},3=${RDB_IPS[2]}"
RDB_CONTROL="${RDB_IPS[0]}:7002,${RDB_IPS[1]}:7002,${RDB_IPS[2]}:7002"
RDB_PEERS="1=${RDB_IPS[0]}:7101,2=${RDB_IPS[1]}:7101,3=${RDB_IPS[2]}:7101"
RDB_EXPIRES=$(date -u -d '+1 day' +%Y-%m-%dT%H:%M:%SZ)

rdb_node --gen-certs --cert-dir certs --nodes 3 --apps observer \
  --control-cluster "$RDB_CLUSTER_ID" --control-voters "$RDB_VOTERS"

{
  printf 'cluster_id = "%s"\nrecovery_epoch = 0\nexpires_at = "%s"\n' "$RDB_CLUSTER_ID" "$RDB_EXPIRES"
  for i in "${!RDB_IPS[@]}"; do
    printf '\n[[voter]]\nnode_id = %d\npeer = "%s:7001"\nclient = "%s:7002"\n' \
      "$((i + 1))" "${RDB_IPS[i]}" "${RDB_IPS[i]}"
  done
} > manifest.toml
openssl genpkey -algorithm ed25519 -out manifest-signing.pem
openssl pkey -in manifest-signing.pem -pubout -outform DER | tail -c 32 > manifest.pub
openssl pkeyutl -sign -inkey manifest-signing.pem -rawin -in manifest.toml -out manifest.sig
```

Keep `RDB_CONTROL` and `RDB_PEERS` for declaration and operator checks.

On each voter, create this layout. The voter resolves relative paths from
`/etc/rdb-pilot/`, where `voter.toml` lives.

```text
/etc/rdb-pilot/
├── voter.toml
├── policy.toml
├── manifest.toml
├── manifest.sig
├── manifest.pub
└── control/
    ├── ca.pem
    ├── voter-N.pem
    └── voter-N.key
```

Copy `manifest.toml`, `manifest.sig` and `manifest.pub` from the operator directory
to a private staging directory on each voter. From the operator's `certs/control/`,
copy `ca.pem` and that voter's certificate and key into the same staging directory.
Keep the signing keys on the operator machine.

Save this block as `voter.toml` in the staging directory. Set the ID, IP and certificate
filenames for that voter.

```toml
[node]
node_id = 1
cluster_id = "<RDB_CLUSTER_ID from manifest.toml>"
recovery_epoch = 0
data_dir = "/var/lib/rdb-pilot/control"

[listen]
peer = "192.0.2.11:7001"
client = "192.0.2.11:7002"

[tls]
mode = "mutual"
ca = "control/ca.pem"
cert = "control/voter-1.pem"
key = "control/voter-1.key"

[authz]
policy = "policy.toml"

[manifest]
path = "manifest.toml"
sig = "manifest.sig"
signing_key_pub = "manifest.pub"
```

Use a dedicated control cluster. With the generated client certificate, the
following policy grants the `rdb` principal its control records. Save it as
`policy.toml` in the same staging directory.

```toml
[[grant]]
principal = "rdb"
prefix = ""
access = ["read", "write"]
```

From the staging directory, install the files and prepare the writable directories.
Set `voter_user` and `voter_group` to the service account and its dedicated group.
Set `n` to this voter's ID. The block removes the staged key after a successful
install and key check. Keep the operator's original in a separate location.

```bash
(
  set -e
  n=1
  voter_user=rdb
  voter_group=rdb
  config_dir=/etc/rdb-pilot
  getent group "$voter_group" >/dev/null || sudo groupadd --system "$voter_group"
  id -u "$voter_user" >/dev/null 2>&1 || sudo useradd --system --gid "$voter_group" --no-create-home --shell /usr/sbin/nologin "$voter_user"
  groups=$(id -nG "$voter_user")
  case " $groups " in
    *" $voter_group "*) ;;
    *) printf '%s must belong to %s\n' "$voter_user" "$voter_group" >&2; exit 1 ;;
  esac
  certificate_key=$(sudo openssl x509 -in "voter-$n.pem" -noout -pubkey)
  staged_key=$(sudo openssl pkey -in "voter-$n.key" -pubout)
  if [[ "$certificate_key" != "$staged_key" ]]; then
    printf 'The staged key does not match the voter certificate.\n' >&2
    exit 1
  fi
  sudo install -d -o root -g "$voter_group" -m 0750 "$config_dir" "$config_dir/control"
  sudo install -o root -g "$voter_group" -m 0640 voter.toml policy.toml manifest.toml manifest.sig manifest.pub "$config_dir/"
  sudo install -o root -g "$voter_group" -m 0640 ca.pem "voter-$n.pem" "voter-$n.key" "$config_dir/control/"
  sudo install -d -o root -g "$voter_group" -m 0750 /var/lib/rdb-pilot /var/log/rdb-pilot
  sudo install -d -o "$voter_user" -g "$voter_group" -m 0700 /var/lib/rdb-pilot/control /var/log/rdb-pilot/control
  certificate_key=$(sudo -u "$voter_user" openssl x509 -in "$config_dir/control/voter-$n.pem" -noout -pubkey)
  installed_key=$(sudo -u "$voter_user" openssl pkey -in "$config_dir/control/voter-$n.key" -pubout)
  if [[ "$certificate_key" != "$installed_key" ]]; then
    printf 'The installed key does not match the voter certificate.\n' >&2
    exit 1
  fi
  rm -- "voter-$n.key"
)
```

## Start and restart

1. As the voter service account, start voters 2 and 3 with this command. Start voter 1 with the same command
   plus `--form` for its first boot on an empty disk. Use the original disks
   and the command below on every later start.

   ```sh
   config-server --config /etc/rdb-pilot/voter.toml \
     --health-listen 127.0.0.1:7004 --log-dir /var/log/rdb-pilot/control \
     --log-max-mb 8 --log-files 4
   ```

   Check `curl -fsS http://127.0.0.1:7004/health` on each machine. Wait for
   `"ready":true` and the same `current_leader` voter ID before declaring rDB.
2. Declare rDB from the operator machine. Save its instance ID together with the control cluster ID.

   ```bash
   rdb_node --declare --nodes 3 --partitions 1 \
     --control "$RDB_CONTROL" --control-tls certs/control --peers "$RDB_PEERS" \
     --machines 1=sbx-1,2=sbx-2,3=sbx-3
   ```

3. Follow `pilots/rdb/multi-machine.md` in the matching
   [Sandbox Gateway checkout](https://github.com/achieveai/SandboxedOstoolsMcpServer).
   Give each Gateway the data CA `certs/ca.pem` and its own
   `certs/node-N.pem` and `certs/node-N.key`. Its control client directory
   needs `ca.pem`, `client.pem` and `client.key` from `certs/control/`.
   Configure forwarding credentials separately.
   Start all three Gateways before waiting for readiness. Each opens its own
   declared rDB member. Keep its rDB directory, Gateway projection database
   and workspace directories on the same host across restarts.

## Verify the first write and service return

Before creating the test sandbox, run this from the operator machine.

```bash
rdb_dev admin replica-status \
  --control "$RDB_CONTROL" --control-tls certs/control \
  --nodes "$RDB_PEERS" --cert-dir certs --app observer --log-dir ./observer-logs
```

Use an operator credential restricted to reading `routes/0` and `partitions/1`
for shared deployments. Pass its credential directory to `--control-tls`.
The example uses the isolated pilot's bootstrap control credentials and the
separate data app certificate for `observer`. Wait for `observed` with three
regular members. An HTTP `/health` response can arrive before the data path
is ready. [Replica-status details](local-cluster.md#check-each-live-replicas-durable-position)

Follow the Gateway guide to create a test sandbox and write a known workspace
file. Record its sandbox ID, mount ID and expected SHA-256. Run the observer
again with `--minimum GENERATION SEQUENCE` immediately after `replica-status`.
Use the generation and durable sequence from a confirmed write. Wait for
`verified` with all three members.

1. Pick a Gateway whose node ID differs from the current owner reported by
   the observer. Run the authenticated exact-file readiness check
   (`pilots/rdb/check-ready.py`) against that individual ingress. It verifies
   the expected cluster, instance and bytes through the owner.
2. In an isolated pilot, gracefully stop the owner's Gateway. You can also
   stop that machine's control voter in the same drill. Keep the two surviving
   machines online. Use the same ingress to read the file and
   confirm a new ordinary file write after takeover.
3. Start the stopped voter first, if needed, then its Gateway on the original
   directories. Check the recovered file bytes. Use a known confirmed position
   in the **current** generation to verify all three copies again. Admit each
   ingress only after its Gateway readiness check also passes.

## Storage and backup limits

Compact workspace writes and background compaction are pilot options in the
Gateway guide. A History compaction input budget applies per member. Allow
room for current and previous workspace data, retained operation data, logs,
and temporary compaction output. The startup example budgets a nominal
96 MiB for diagnostic log files across three control voters.
[Voter log settings](../../crates/config-server/README.md#flags)

For a backup, pause Sandbox writes while taking the matching data and signed
control cut. The limit per data archive is **256 MiB** by default and **512 MiB**
with `--large-workspace-archive`. On `mcp-gateway-rdb-backup`, place the flag
before the action on capture or seal, export, validate and restore. Pass the
same flag to `rdb_restore_control` for the paired control restore. Check the
measured cut size before a maintenance window.
[Paired backup and fresh restore](../runbooks/backup-restore.md#restore-a-signed-control-backup-paired-with-sbx-data)

The Gateway's opt-in file-chunk cleanup validates the workspace under a
three-member write pause. Each cut is limited to **16 chunks** and **8 MiB**
of unused file data. The result counts logically removed bytes. Physical
space recovery depends on background compaction. See `pilots/rdb/backup.md`
in the matching Gateway checkout.
