# Embed rDB in your own Rust project

rDB runs inside your process. It keeps its data in one folder you name, and it needs a running
rEtcd cluster for its control records. This guide takes a new crate outside this repository to a
working app. `crates/rdb-pilot` (`pilot_kv`) is the worked example; every step here is how it is
built.

> **Warning: your folder belongs to one rEtcd.** The folder records which rEtcd it was opened
> against. If you `clean` that rEtcd, or point the app at another one, the folder refuses to open
> for good (`Mismatch`, below). Nothing is lost from the folder, but nothing opens it either.
> Never run `local-cluster.sh clean` on the rEtcd your app's data needs.

## 1. What you need

- **Rust** stable, 1.89 or later, MSVC target on Windows.
- **libclang**, because RocksDB's build runs `bindgen`. You set no environment variable for it:
  - Linux (Debian/Ubuntu): `sudo apt-get install build-essential libclang-dev`. `libclang-dev`
    is the package that provides the unversioned `libclang.so` that `bindgen` searches for
    (`/usr/lib/llvm-*/lib`); install it rather than setting a path. Other
    distributions: install their libclang development package.
  - Windows: `winget install LLVM.LLVM`. The default install folder is found automatically.
  - Only if LLVM is in an unusual place, set `LIBCLANG_PATH` to the folder that holds
    `libclang.so` / `libclang.dll`. An environment variable always wins.
  - This repository no longer sets `LIBCLANG_PATH` in `.cargo/config.toml` (ADR-0017, note
    2026-11-08). Cargo's `[env]` cannot be limited to one OS, so it used to hand Linux builds a
    Windows path and they failed with `Unable to find libclang`.
- **Time for the first build.** It compiles RocksDB from source: 5 to 10 minutes on a cold
  build (7 min 08 s for an outside crate on the dev host, 2026-10-24). Later builds reuse it.
- This repository, as a path or a git dependency (section 2). Nothing is published to crates.io.

## 2. Your `Cargo.toml`

Replace `<checkout>` with the absolute path of this repository, forward slashes on Windows too.

```toml
[package]
name = "my-app"
version = "0.1.0"
edition = "2021"

[dependencies]
rdb-api = { path = "<checkout>/crates/rdb-api" }          # the database
config-core = { path = "<checkout>/crates/config-core" }  # the ConfigStore trait
config-client = { path = "<checkout>/crates/config-client" } # the rEtcd gRPC client
tokio = { version = "1", features = ["rt-multi-thread", "time"] }
serde_json = "1"                                          # to save a request (section 5)

# RocksDB is unusably slow unoptimized. Optimize dependencies, keep your own code debuggable.
[profile.dev.package."*"]
opt-level = 2
```

Or depend on a pinned commit instead of a checkout. A git dependency makes cargo clone the whole
workspace and pick each crate out of it by name, so name every crate you use and pin one `rev`
for all of them:

```toml
rdb-api       = { git = "https://github.com/achieveai/rDB", rev = "<commit>" }
config-core   = { git = "https://github.com/achieveai/rDB", rev = "<commit>" }
config-client = { git = "https://github.com/achieveai/rDB", rev = "<commit>" }
```

- **tonic.** rDB uses tonic 0.12 and prost 0.13 inside `rdb-api` and `config-client`. If your
  crate has its own gRPC stack on another tonic version, cargo links both; that works, but the
  two do not share types. Keep your own tonic types out of calls into rDB (rDB's public API
  uses none). Do not try to unify the versions with `[patch]`.
  Linking both costs build time and binary size (for example axum, prost and tower each appear
  twice), not correctness.
- **Disk.** RocksDB compiles from source. A debug target directory for a crate that uses rDB
  reached 13 GB in one real workspace, so plan for that on build machines.

- Never use `workspace = true` keys; they only work inside this repository.
- **`Cargo.lock`.** A dependency's lock file is never read. If your crate has no lock yet, you may
  copy this repository's `Cargo.lock` in before the first build to start from the versions rDB
  was tested with; cargo adds your crate and drops what you do not use. If your workspace
  already has a lock, keep it: cargo resolves rDB's crates into it and you do not need to copy
  anything.
- Optional: `config-log = { path = "<checkout>/crates/config-log" }` gives JSONL logs you can
  query with DuckDB. `pilot_kv` uses it.

## 3. Run rEtcd for development

One way, from the checkout, in Git Bash:

```bash
scripts/local-cluster.sh up --dir C:/my-app/rEtcd --base-port 28400
```

- It starts three rEtcd nodes and prints their client ports: `base + 2`, `base + 12`,
  `base + 22` (here 28402, 28412, 28422). Your app passes all three.
- Give it its own `--dir` and `--base-port`; never share them with another project.
- **One rEtcd holds one rDB folder.** A new folder opened against an rEtcd that already serves
  another folder is refused with `Mismatch` ("this control store already holds another
  database"). The new folder is left empty. For a second folder, start a second rEtcd with
  another `--dir` and `--base-port`.
- Stop it with `scripts/local-cluster.sh down --dir C:/my-app/rEtcd`; start it again with `up`
  and the same arguments; rEtcd keeps its data across a `down` and `up`.
- `clean` deletes the cluster's data. See the warning at the top.

It runs without TLS and with every caller allowed. That is for one machine, never production.

### TLS to rEtcd: nodes on other machines

**Plaintext to rEtcd is refused unless every node is on a loopback IP** (ADR-rdb-0024). A
declaration, an open (a node process's or an app's, `DbConfig::local` empty) and an
`rdb_node` start are each refused, with nothing written, when the
store is plaintext and any `nodes/` record names a host that is not `127.x.x.x` or `::1`. A
host name counts as another machine, `localhost` too. The refusal names the node and its
address, and says to pass `--control-tls`.

There is no `DbConfig` field for it. The open reads the security your store reports, so build
the rEtcd client under mutual TLS and pass it:

```rust
let tls = rdb_api::net::certs::load_control(std::path::Path::new("certs/control"))?;
let client = config_client::GrpcClient::connect(
    endpoints,
    config_client::GrpcClientOptions {
        tls: config_client::TlsMode::MutualTls(tls.mtls),
        ..config_client::GrpcClientOptions::default()
    },
)?
.with_cluster_id(tls.cluster); // without it a leader hint is not followed under TLS
let store: Arc<dyn ConfigStore> = Arc::new(client);
```

- The folder holds `ca.pem` (the CA rEtcd's voters are signed by), `client.pem` and
  `client.key`. Every rDB process shares that one client certificate. The `--gen-certs` one
  names `retcd://<cluster>/client/rdb`; a production one may name any client principal
  rEtcd's `[authz] policy` grants read and write on `""`. The loader takes any client name
  and logs it (`control_tls_loaded`, field `principal`).
- For development, `rdb_node --gen-certs --cert-dir C --control-cluster <32 hex>
  --control-voters 1=HOST,2=HOST,3=HOST` writes `C/control/` with those three files and one
  `voter-N.pem`/`.key` per voter. Production brings its own files in that layout.
- `rdb_node`, `rdb_dev` and `rdb-server` take `--control-tls C/control`. Only `rdb_node`
  refuses plaintext at its own start; the others meet the open's refusal, an app open
  included. `rdb_dev --control-tls` needs `--control`.
- `--gen-certs` makes its folder and `control/` `0700` and every key `0600` on Unix.
- `scripts/docker-multihost.sh` runs the whole path on separate container IPs; see
  `docker/README.md`.

## 4. Open, wait, use, shut down

```rust
use rdb_api::{Db, DbConfig, Timeouts};
use std::error::Error;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

// Print an error with `{}`, not `{:?}`: its text says what failed, and most end with the next step.
fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    // Plain gRPC (TlsMode::Insecure is the default): for a local rEtcd only.
    let client = config_client::GrpcClient::connect(
        vec![
            "127.0.0.1:28402".into(),
            "127.0.0.1:28412".into(),
            "127.0.0.1:28422".into(),
        ],
        config_client::GrpcClientOptions::default(),
    )?;
    let store: Arc<dyn config_core::ConfigStore> = Arc::new(client);
    let config = DbConfig {
        partitions: None,
        ack_floor: true,
        dir: "C:/my-app/data".into(),
        hold: Vec::new(),
        timeouts: Timeouts::default(),
        dedup_cap: None,
        dedup_retention: None,
        history_keep: None,
        history_budget_bytes: None,
        local: rdb_api::db::ALL_NODES.to_vec(),
        links: None,
        client: rdb_api::db::DEFAULT_CLIENT,
        boot: None,
        storage: rdb_api::StorageOptions::default(),
        failover: None,
        // Only a node of a declared database uses it (#80 S1b): see below.
        addresses: None,
    };
    // The same call opens a new folder or one that already holds data.
    let mut db = rt.block_on(Db::open(config, store, rt.handle().clone()))?;
    // Ready: node 1 admits writes. Errors if not ready in 60 s, if a reopen's repair failed,
    // or if node 1 stopped in this open.
    db.wait_ready(Duration::from_secs(60))?;
    db.put(b"greeting", b"hello", None)
        .map_err(|refused| refused.error)?;
    // `value` is `Some((version, bytes))`, or `None` when the object is absent.
    match db.get(b"greeting")?.value {
        Some((version, bytes)) if bytes.as_ref() == b"hello" => {
            println!("read back hello at version {version}");
        }
        other => return Err(format!("read back {other:?}, not hello").into()),
    }
    db.shutdown();
    Ok(())
}
```

- `Db::open` is async; run it on your runtime. `wait_ready`, `put` and `get` are plain blocking
  calls. Do not call them inline from an async task: wrap the `Db` in `AsyncDb`
  ([Async calls](#async-calls)), whose calls never block a tokio worker.
- The runtime whose handle you pass must keep running until `db.shutdown()` returns. Control
  calls to rEtcd, watches and the reopen's repair run as tasks on it, also while your thread
  sits in `wait_ready`, `put` or `get`. A multi-thread runtime, as above, does that. A
  current-thread runtime runs its tasks only inside its own `block_on`: once `block_on`
  returns, those tasks stop, and an open that still needs them does not reach ready.
- Every error here returns from `run`. `main` prints its text, which says what failed and, for
  most errors, the next step (`InUse`, for one, says to close the other open), and exits with
  code 1. A `Db` that is dropped on the way out shuts itself down. In a real app, match on the
  error instead: section 6 gives the step for every refused open.
- On success it prints `read back hello at version N`. Run it a second time: the same code
  reopens the folder (section 5), the `put` writes a new version over the old one, and the line
  shows a higher `N`. `got.value` is `Some((version, bytes))`, or `None` for an absent object.
- A refused `put` says how to send it again in `refused.error.no_mutation`. False: it may have
  applied, so send the same request, from `refused.request`, with `db.resend`. True: it wrote
  nothing, so send it as a new write (section 5, "When writes pause"). The sample just returns
  the reason.
- Open-to-ready took about 2.7-2.9 s on the dev host for a new folder, and about 5.5 s for a
  reopen (`pilot_kv`, see section 7). Most of it is fixed waits inside rDB, not work. Do not treat
  those figures as a promise.
- Call `shutdown` before you exit. A killed process is safe too: see section 5.

### A transaction and a map

`txn` writes several objects at once: all of them land, or none. `write` with `Change::Map`
changes a map's entries; `read` with `Look::Members` reads them a page at a time. Both functions
take the `db` from the sample above. `rdb_api::db::DEFAULT_GROUP` is the group `put` and `get`
use; name it in every `TxnPut`.

```rust
use rdb_api::db::DEFAULT_GROUP;
use rdb_api::{Change, Db, ElemOp, Look, Seen, TxnPut, Value};
use std::error::Error;
use std::time::Duration;

/// Two objects in one transaction: both are written, or neither. `if_version: Some(v)` writes
/// only while the object is still at version `v`; a change since then refuses the whole
/// transaction with `CONDITION_FAILED`, nothing written.
fn transfer(db: &Db) -> Result<(), Box<dyn Error>> {
    let seen = db.get(b"acct-a")?.value.map(|(version, _)| version);
    let ok = db
        .txn(
            &[
                TxnPut {
                    group: DEFAULT_GROUP, // where `put` and `get` work
                    object: b"acct-a",
                    value: b"90",
                    if_version: seen,
                },
                TxnPut {
                    group: DEFAULT_GROUP,
                    object: b"acct-b",
                    value: b"10",
                    if_version: None, // write over whatever is there, or create it
                },
            ],
            Duration::from_secs(5), // the deadline; at most 30 s
        )
        .map_err(|refused| refused.error)?;
    println!("both written at {:?}", ok.seq);
    Ok(())
}

/// A map: put two entries in one write, then read every entry, 100 at a time.
fn profile(db: &Db) -> Result<Vec<(Value, Value)>, Box<dyn Error>> {
    let text = |s: &str| Value::Text(s.to_owned());
    db.write(
        b"profile",
        Change::Map(vec![
            ElemOp::Put(text("name"), text("ada")),
            ElemOp::Put(text("lang"), text("rust")),
        ]),
        None,
    )
    .map_err(|refused| refused.error)?;
    let mut entries = Vec::new();
    let mut after = None; // start from the first entry
    loop {
        let read = db.read(b"profile", Look::Members { after, limit: 100 })?;
        let Seen::Members(page) = read.seen else {
            return Err(format!("profile is not a map: {:?}", read.seen).into());
        };
        let full = page.members.len() == 100;
        after = page.members.last().map(|last| last.key.clone());
        for member in page.members {
            entries.extend(member.value.map(|value| (member.key, value)));
        }
        if !full {
            return Ok(entries);
        }
    }
}
```

- `transfer` refuses with `CONDITION_FAILED` when `acct-a` changed after the `get`. Read again
  and decide; nothing was written.
- One transaction holds at most `rdb_api::MAX_OPS` puts, all in one group.
- A map key or value is any `Value`; here, text. `Look::Members` lists them in key order.
- Sets work the same way with `Change::Set` and `ElemOp::Add` / `ElemOp::Remove`.
- This code is compiled and run by the rows in `crates/rdb-api/src/db/reopen_tests.rs`
  (`guide_sample`), so it matches this release.

### Async calls

Every `Db` call but `open` blocks its thread until the node answers (#146). Called inline from
a task, it parks a tokio worker for the whole call. On a current-thread runtime it can also wait
for a task that cannot run: `db.route(..)` on a cold cache waits for a control read on the
`Db`'s own runtime, and answers `UNAVAILABLE "did not read within"`.

`rdb_api::AsyncDb` wraps an `Arc<Db>` and runs each call, unchanged, on tokio's blocking pool
(`spawn_blocking`), so no worker waits:

```rust,ignore
let db = AsyncDb::new(Arc::new(Db::open(config, store, handle).await?));
db.wait_ready(Duration::from_secs(30)).await?;
let put = db.put(group, Bytes::from_static(b"k"), Bytes::from_static(b"v"), None).await?;
let got = db.get(group, Bytes::from_static(b"k")).await?;
db.shutdown().await.ok();
```

- The calls are `wait_ready`, `put`, `get`, `read`, `write`, `txn`, `txn_as`, `resend_within`,
  `status`, `route` and `ownership_events`. `scoped(scope)` gives a tenant's handle (see
  [Scopes, groups, list and delete](#scopes-groups-list-and-delete)). Each names its group; each answers exactly what the
  sync `_in` call answers, with the same timeouts, errors and retry rules.
- `txn` and `txn_as` take `Vec<TxnWrite>`, the owned form of `TxnPut`.
- `status(group, request, generation)` is `status_in`. Ask with the write's generation: with
  the ack floor on, asked with `None`, an acknowledged write answers `Unknown`.
- `ownership_events()` returns a `tokio::sync::mpsc::Receiver`. One blocking-pool thread carries
  the events for as long as the receiver lives; it lets go within 100 ms of the receiver being
  dropped. So size the pool (`max_blocking_threads`) to at least the receivers you keep plus
  one, or every other call, `shutdown` included, queues behind them.
- `db.db()` gives the `Db` for the calls that never block: `ownership` and `still_owner`. Admin and dev calls have no async form; wrap them in `spawn_blocking` yourself.
- Await the calls inside any tokio runtime: its blocking pool runs them. That pool is bounded
  (512 threads by default). Past that, calls queue on the pool; no worker blocks.
- A panic inside a call reaches the task that awaited it, as the sync call's panic would.
- **Dropping a write's future does not cancel the write.** It stops the wait only: a `put`,
  `txn` or `write` already on the pool runs on and may apply, and its request id is lost with
  the future. That is intended. When exactly-once matters, write under a request id you saved
  before the call (`app_request_id(n)`): `txn_as` here (a one-put transaction for a single put),
  or `Db::put_as` and `Db::txn_as` on the sync `Db`. Then ask `status` with that id first.
  `resend_within` takes the request as sent (`PutOk::sent`, or `PutError::request` when one
  was sent), which a dropped future never handed back.
- A call the pool never ran (the runtime shut down first) sent nothing. `put`, `write` and
  `txn` answer `no_mutation` true; `txn_as` and `resend_within` answer false for a reused id,
  because an earlier send may have applied. `wait_ready` and `shutdown` panic then instead,
  having no error to return.
- Dropping the last `AsyncDb` (and the last `Arc<Db>`) inside a task drops the `Db`, whose
  `Drop` stops and joins its node threads, on that task's thread. End with
  `db.shutdown().await`, which does that on the blocking pool. It answers `Err(db)`, doing
  nothing, while another clone is alive.
- A runtime that is dropped waits for the blocking-pool calls still running.
- To restart an embedded `Db` that runs its own links: `db.shutdown().await`, then shut the
  `Net` down (`Net::shutdown`, which #81 adds), then drop the `Db`, the `Net` and the `Links`,
  then open again. A `Db` shutdown does not stop its `Net`.

### How big a transaction can be

A transaction must fit one record of at most 1,048,576 bytes
(`rdb_core::replication::append::MAX_ENVELOPE_BYTES`). For byte writes (`put`, `put_in`, `txn`,
`txn_as`), this sum is exact:

```text
record = 265 + for each put: value_len + id_len + zero_bytes_in_id + 65 + head + create
```

- **265** is the cost of the transaction, however many puts it has.
- **65** is the cost of each key: 15 for its key layout, 10 for its write framing, 40 for the
  object header.
- **head** is the value's length prefix: 1 byte under 24 bytes, 2 under 256, 3 under 65,536,
  and 5 from there up.
- **create** is 1 when the object does not exist yet and `if_version` is `None`, otherwise 0.
- A zero byte in an object id is stored as two bytes, so it counts twice.

To size a cap, use the upper bound for every put: `value_len + id_len + zero_bytes_in_id + 71`.

- 768 KiB of values (786,432 bytes) fits in any transaction of up to `MAX_OPS` (255) puts whose
  ids count at most 955 bytes each, with each zero byte counted twice: 955 bytes with no zero
  byte, or fewer with some (an id of 955 zero bytes counts 1,910). That bound comes to
  1,048,327 bytes.
- The largest single value a put takes is `MAX_VALUE`, 1,044,480 bytes, for any id. A byte
  write over the bound is refused by the `Db` with `TOO_LARGE` before it is sent (see
  [Size limits](#size-limits)). So is a byte document one byte over: a `Change::Doc` that is
  one `Op::Replace(Value::Bytes(..))`, the shape a byte put writes.

A `write` of a map, a set, a list, or a `Change::Doc` that is not a byte document, one byte over
the record, is refused by the compile, with the kernel's `record_len`, as `INVALID_ARGUMENT`
(`over the 1 MiB limit for the whole write`), and nothing is written. A byte document over
`MAX_VALUE` is `TOO_LARGE` instead (above). A `txn` whose puts fit one by one but not together
is refused first by the `Db`'s upper-bound sum, as `TOO_LARGE` (`Limit::Write`), before the
kernel's admission check (`envelope_bytes`) could see it.

- The ack floor uses only the room a transaction leaves, so it is not part of the sum.
- `write` (`Change::Doc`, maps, sets, lists and blob chunks) has the same limit, but its overhead
  differs, so this sum does not apply to it.

### Size limits

Every limit below is checked by the `Db` before anything is compiled or sent (#148). Over one,
the call is refused with `TOO_LARGE` and `retry: Definitive`, and nothing is written. A read, or a
write under a fresh request id (`put`, `put_in`, `txn`, `write`, `write_in`), also answers
`no_mutation: true`. A write under the caller's request id (`put_as`, `txn_as`, `write_as`,
`write_as_in`) answers `no_mutation: false`: this send wrote nothing, but an earlier send under
that id may have applied, so ask `status` with it. A `resend` carries a request already compiled
and is checked against no limit here; it answers `no_mutation: false` on every refusal. The same
call fails the same way, so make it smaller. `ApiError::too_large()` returns a
`TooLarge { limit, size, max }`: which limit, the size the call carried, and the maximum.

| Limit (`rdb_api::Limit`) | Constant | Maximum | Applies to |
|---|---|---|---|
| `ObjectId` | `MAX_OBJECT_ID` | 1,024 bytes | Every write and read |
| `Key` | `MAX_KEY` | 1,024 bytes | A map key or set member, and `Look::Members { after }` |
| `Value` | `MAX_VALUE` | 1,044,480 bytes | Each value of `put`, `put_in`, `put_as`, `txn` and `txn_as`, and a byte document (`Change::Doc`) |
| `Write` | `MAX_WRITE` | 1,048,576 bytes | A whole `put` or `txn`, by the upper-bound sum above |
| `Ops` | `MAX_OPS` | 255 | The ops of one change, and the puts of one `txn` |
| `Chunk` | `rdb_value::blob::MAX_CHUNK` | 1,044,480 bytes | One `Change::Chunk` |

- `MAX_VALUE` is fixed: it does not move with the id. A value of up to `MAX_VALUE` bytes fits one
  put under any id the `Db` accepts. Values above it, up to the old id-dependent ceiling, were
  accepted before #148 and are refused now. Values already stored stay readable.
- A "1 MiB" value (1,048,576 bytes) does not fit, and never did. Store larger data as a blob:
  `Change::Chunk` with chunks of at most `MAX_CHUNK` bytes, then `Change::Publish`.
- For `Write`, `size` is the upper-bound sum, never below the exact record. So a write at the
  limit always passes, and no refusal from the compile or the kernel lands first.
- An over-long object id answers first. In a byte write, a value over `MAX_VALUE` answers
  before the whole write.
- A page `limit` over `MAX_PAGE` and a deadline over `MAX_TXN_DEADLINE` are not sizes. They stay
  `INVALID_ARGUMENT`.
- Only the `Db` raises `TOO_LARGE`, so `too_large` is never set on an answer that came over a
  link. The gateway sends wire kind `TOO_LARGE` with gRPC code `INVALID_ARGUMENT`.

### More than one partition

`DbConfig::partitions` sets how many partitions a database is formed with, 1 to 512
(`Some(1)` and `None` form one). The count is fixed when the database is formed. An open that
asks for a different count is refused with `OpenError::Mismatch`.

Above one partition, every call must say which affinity group it is in:

- Use `put_in`, `get_in`, `read_in`, `write_in`, `write_as_in` and `status_in`.
- `txn` and `txn_as` already carry the group, on each `TxnPut`. The first put's group picks the
  partition. Mixed groups are still `CROSS_AFFINITY`.
- A call with no group is refused with `INVALID_ARGUMENT`, naming the call and what to use.
- `get_previous` has no group form, so it is refused.
- `promote` is refused above one partition. Use `promote_partition`, below.
- `move_copy`, `pinned_members`, `rebuild` and the dev damage tools are refused for now.

The key map is a compatibility promise. `rdb_api::affinity_hash(TENANT, group)` gives the same
answer in every rDB version, so you may store it. Store the group and this hash, never a
partition id. `partition_of(hash, n)` is only valid while the database has its original
partitions; a partition that later splits can leave it naming the parent of a key.

Do not open such a database with an older build: that build knows nothing of the extra
partitions and would treat it as partition 1.

**Seeing and moving partitions.** `db.readiness()` returns one `PartitionReady` per partition:
its owner, whether it is ready, and if not, why (`NoLink`, `NoAnswer`, `Recovering`, `Paused`,
`Fenced`, `Faulted`). It asks every owner at once and waits at most `Timeouts::read`.

`db.promote_partition(partition, to, drop)` moves one partition off a **dead** or host-faulted owner. Any `Db`
can call it, an app-only `Db` on a peer too (`lr promote 3 --partition 2`, rdb_dev
`admin promote 3 --partition 2`).

- **It waits out the owner's grant.** It waits until the owner's last grant expiry plus 0.2 s
  of margin is proven past. With default budgets that is 6.2 s after its last renewal: the
  default grant is 6 s (`Budgets::SPEC_DEFAULTS.grant_millis`, which `Db::open` uses). If the promote is already waiting and the app retries at once, a partition's writes
  stop for up to the grant plus about 0.45 s. The app's own pause between retries adds to that.
  The figures were measured when the default grant was 3 s (3.0 to 3.4 s, and 3.2 to 3.6 s with
  a pause between retries); they have not been measured again at 6 s.
- **A live owner is refused**, as `PromoteError::OwnerAlive`, and nothing is written. Unless its
  grant is already frozen, the owner must not answer a look without a host fault, and its grant
  must not be renewing. `promote_partition` returns
  `PromoteError`, so match on it: do not retry `OwnerAlive` while that node lives.
- **A faulted owner is not live.** An owner whose look answers with a host fault serves nothing
  for the rest of its boot, so it counts as not answering: the promote waits out its grant, as
  for a dead one, and logs `promote_owner_faulted`. No freeze is needed first (issue #122).
  With `DbConfig::failover` set, the planner does the same by itself: once a faulted owner's
  grant has run out it moves every partition of that owner, logging `planner_node_silent` with
  reason `owner_faulted`, and raises no `planner_owner_alive_not_serving` (#122 half B; the
  owner's answer to Q13 on #81). A slow owner that answers without a fault is still only alerted.
- **A failover past a rebooted host may have lost writes** (#177). After a failover onto a
  copy whose host may have rebooted, rDB logs WARN `failover_possible_loss` (logger
  `rdb_api::failover`) and sets `NodeStatus::possible_loss`. Alert and re-check the group, then
  clear it with `Db::ack_possible_loss(generation)` (`admin ack-possible-loss`). Writes are not
  blocked by it.
  - When: the planner promoted while some member reported a copy restored after its owner
    died, and that copy's host had a different OS boot from the one its folder recorded
    (`os_boot_changed`), or one rDB could not compare (`os_boot_unknown`). A rebooted host may
    have lost writes its store had not yet flushed, so a write acknowledged before the
    failover may be on no copy.
  - The fields, on the WARN line and on `PossibleLoss`: `partition`; `copy`, the node promoted,
    whose store holds the record; `generation`, the generation the promote made, which the
    ack names; `applied`, the last seq that copy held when it took over (writes above it,
    acknowledged before the failover, are the ones to re-check); `reason`, `os_boot_changed`
    or `os_boot_unknown` (`PossibleLossReason`).
  - The record is kept on the promoted copy's store and survives restarts and later
    failovers. The WARN is logged once when the promote is chosen and again at each open
    while the record stands. `admin promote` by hand stores none.
  - The ack clears it only for its own generation: another number is `INVALID_ARGUMENT` and
    clears nothing, so a stale ack cannot clear a newer record. Before reporting that no record
    stands, the ack checks the formation nodes and the durable `nodes/` registry, including
    removal tombstones. Any registered node whose marker cannot be read leaves absence
    unknown (`UNAVAILABLE`). A malformed `nodes/` key yields `INCOMPATIBLE_VERSION`. Both
    errors leave the ack unsent. A retired holder that remains unreachable has no supported
    operation to certify its marker absent. The empty scan must finish before its deadline. If all checked nodes report no record, success reflects the registry snapshot and
    each node’s marker when read. A concurrent promotion can create a newer marker.
    A missing reply after dispatch leaves the clear outcome unknown. Read node status
    or retry the same generation. Discovery assumes the registry has been maintained by rDB;
    manual deletion of historical node records is unsupported.
    Only an admin app may ack, as for `forget_tail`. It logs INFO
    `failover_possible_loss_acked`. One partition only in this release: the ack is refused
    above one partition.
  - A rebuild keeps or moves the record with the copy's folder. `admin rebuild N` without
    `--wipe` restarts node N on its own folder, so the record stands. With `--wipe` the folder
    is moved aside (never deleted), so the record goes with it and the node comes back with
    none. A rebuild of a quarantined owner's copy always wipes.
- **Run them at once.** Promotes of different partitions do not wait for each other, and they
  share the one grant wait. Give each its own thread: the call blocks.
- **The freeze is the whole node's.** The first promote freezes the dead node's grant, so every
  partition it still owns stops until that partition is moved too, or the node restarts with
  a failover planner running (below). Move each one, or restart it. A partition the planner
  cannot move (`lone_survivor`: fewer than two other copies answer) stays on the node, still
  `Serving`.
- **A restarted node takes back what it still owns, when a planner runs** (#172). With
  `DbConfig::failover` set, the restarted node's open waits for the planner instead of failing:
  once the planner sees the new boot, and every partition the node still owns is `Serving`, it
  deletes the old boot's frozen grant, and the open heals those partitions with the node as
  owner at a new generation. No `admin promote` is needed. The open logs
  `heal_grant_frozen_waiting` once while it waits; the planner logs
  `planner_frozen_grant_cleared`. This is what brings back a host that was killed or hung and
  then restarted while one of its partitions had no second copy to move to. The planner clears
  each frozen node on its own; several at once (a rack after a power cycle) is not tested. The
  wait ends at the heal's deadline (the grant, its margins and 10 s).
- **Without a planner, or with a move under way at the first look, the open still fails.**
  With failover off, or any partition the node owns in `Fencing` or `FencingDrained` when the
  heal first reads the frozen grant (a promote is under way), its open fails with
  `HealError::Frozen` at once; those partitions can still be moved while it runs. Above one
  partition the error names the partitions it still owns; with one partition it names only the
  node. Once the open has started waiting for the planner, a promote's `Fencing` seen later
  does not end the wait: it keeps polling to its deadline (`heal_grant_frozen_fence_seen`), so
  a clear the planner already queued can land and the promote resolve.
- **If the planner never clears it, the open says so.** At the deadline, with every owned
  partition still `Serving`, the open fails `HealError::Frozen` saying the planner did not
  clear the frozen grant before the deadline: check that a failover planner runs and sees the
  node's new boot, then open again. It does not advise `admin promote`, which is refused while
  the node answers. If the grant was last seen held, not frozen (another open, such as a live
  copy of the folder at another path, acquired it), the open fails `HealError::NotCleared`
  with that advice instead.
- **A promote that races the clear never makes a second owner.** If a promote of a partition
  the restarted node owns runs while the planner clears its grant, one of these happens:
  - A planner promote, or an operator promote over more than one partition, that wrote
    `Fencing` before the clear's delete and froze after it: refused as
    `PromoteError::OwnerAlive` ("it came back during the promote"), and its `Fencing` write is
    undone. Nothing moves.
  - A single-partition operator promote in the same place: it recreates the grant frozen and
    takes the partition over.
  - A promote whose freeze came before the clear's delete, and whose target binds the proof
    after the delete: it cannot commit. The target refuses the proof (`routed_fence_refused`),
    the node's heal commits, and the promote ends `PromoteError::Superseded` naming the node.
  - The same, with the target binding the proof before the delete: the target's commit and
    the node's heal commit race on one compare of the partition record, and only one lands.
    If the target lands first it owns the partition, and the node's heal stops
    (`OvertakenByPeer`). If the heal lands first, the promote ends `PromoteError::Superseded`
    naming the node.

  If the node's heal planned against a `Fencing` write that the promote then undid, the heal's
  first commit is refused (`CasContention`). The same open plans it again against the record
  as it now is and heals the partition (`heal_replan_after_conflict`); no second open is
  needed, also when the node's other partitions have already taken writes. If that second
  plan fails, `wait_ready` returns `ReadyError::Heal` with the reason. Until that commit, no
  process admits writes on the partition, though its record still names the node.
- **A frozen node cannot lead again at the boot that was frozen.** It can start and hold copies,
  but a promote onto it is refused as `PromoteError::TargetFrozen`. After a restart (a new
  boot) whose partitions are all `Serving` (none at all included), a failover planner, where
  one runs (`DbConfig::failover`), deletes the frozen grant (#81 X2, #172), and the new boot
  can be chosen and promoted again like any regular copy. With no planner running the frozen
  grant stays, and the node only holds copies.
- **Other partitions that had a copy on the dead node pause too.** A partition keeps writing for
  about 2 s after losing a copy, then pauses. It drops that copy by itself about 12 s after the
  node died and resumes. That is not caused by a promote and a promote does not shorten it.
- **While a node is down, a surviving node that restarts cannot finish opening until the dead
  node returns or the partitions it co-owns are promoted with `--drop`, which costs that
  surviving node its leadership** — after a host crash or reboot. A process restart on the same
  OS boot can heal without the dead node: see the amendment below. Its open keeps logging `heal_retry` for the dead node. The
  way out: stop the surviving node, then `lr promote 3 --partition 1 --drop 2` for each partition
  it owns that has a copy on the dead node (here node 1 owns partition 1, node 2 is dead, and
  node 3 takes over). The cost: the promote freezes the surviving node's grant, so it holds
  copies from then on and cannot lead again at that boot (after a restart, a running failover
  planner clears the freeze, #81 X2 and #172), and the moved partition stays paused
  until its other copy is back, because that copy was on the stopped node.
- **Amended 2026-11-20 (R5, reopen heal, arch-s2 B1 / A-R271; PR #181 ruling A,
  ADR-rdb-0028): after a process restart, an owner with `Timeouts::live_readd` on heals with
  a majority of its copies.** The bullet above still holds after a host crash, and it holds
  whenever `live_readd` is off.
  - **Issue #169 (a restarted owner waits for a down copy) is fixed only with
    `Timeouts::live_readd` on** (`rdb_node --live-readd`). With it off, the default, the reopen
    waits for every copy, as before R5, and logs `heal_wait_all` with reason `live_readd_off`.
    Each open logs the setting as `db_open_live_readd{enabled}`.
  - **Process restart, same OS boot (Linux), `live_readd` on:** the owner's open does not wait
    for a copy that is down, when a majority of the partition's pinned non-shadow members, the
    owner included, is up and the down copy's grant (`grants/{node}`) is frozen or proven
    expired on the owner's clock. It logs `heal_proceed_without` and leaves that copy out. A
    copy with a live grant is waited for: it may be alive with a slow link. A copy that has
    stopped no longer renews its grant. Its expiry can be proven only while the owner's clock
    has an admissible bound. With no bound established the heal waits as `no_clock_bound`;
    with a sample that is too old or whose error is too wide it waits as
    `copy_not_proven_down`. With an admissible bound the expiry is proven at most one grant
    lifetime plus the clock margins after the copy stopped, and the heal's next look after
    that leaves it out. A copy that is alive keeps renewing its grant, so while it renews and
    its link to the owner is missing there is no fixed wait. The wait ends when the link comes
    up, when the copy's grant is frozen, or when the copy stops renewing and the owner proves
    its grant expired. A copy with no grant record
    is waited for one heal window (`no_grant_record`), then
    left out too (`evidence=no_grant_after_window`). That costs availability only, never an
    acknowledged write.
  - **How a left-out copy comes back:** by #107's live re-add, once its link has been up for
    5 s, whether it never stopped or started again. No record proves which boot a left-out
    copy runs: a frozen or expired grant can name an older process of a node that already runs
    again. Memory only: if the owner restarts again before the copy is back, the copy returns
    only when its own node restarts, as after any drop.
  - **Set `live_readd` the same on every node.** Each step is the owner's: its setting decides
    whether the heal leaves a copy out and whether it re-adds it. The setting travels with the
    landing (protocol 10), so the returning copy follows the owner's, not its own (see "Mixed
    settings" under `Timeouts::live_readd`). It never loses a write.
  - **Host crash or reboot:** the owner waits for every copy, as above, or for
    `admin forget-tail`. Writes are acknowledged before they are synced to disk (spec §5.2
    steps 3, 6 and 7), so after a crash the down copy may be the only one holding them.
  - Each attempt that waits logs `heal_wait_all` with its first wait reason, and again when
    that reason changes. The reasons: `os_boot_changed`, `os_boot_unknown`,
    `unsupported_platform`, `live_readd_off`, `no_majority`, `partition_forming`,
    `copy_not_proven_down`, `grant_unread`, `grant_undecodable`, `no_grant_record` or
    `no_clock_bound`. One more reason is not a wait: `decided_past_deadline`. Only a late
    **decision** gets it: the heal decided it may leave a copy out, but only after its
    attempt's deadline. That attempt acts on nothing and logs `heal_leave_out_expired`. A late
    **wait** keeps its own reason and logs `heal_wait_all` as any wait does: with the attempt's
    first wait reason, and again when that reason changes. Both end the attempt, and the heal
    tries again by itself, with a new window. An attempt also ends `PeersUnknown`, keeping its
    wait reason, when its next look at the links would fall at or past its deadline; it too is
    retried. After a late decision there is nothing to do. After a late wait the new attempt
    asks again. With `live_readd` on it leaves the copy out, and needs nothing from you, when
    the copy's grant is frozen (`evidence=grant_frozen`), its expiry is proven
    (`evidence=grant_expired`), or it has no grant record past one heal window
    (`evidence=no_grant_after_window`); the copy comes back later by #107's live re-add. Only
    a wait that ends in none of those must have that copy back: start node N, as the error
    says ("start node N, then open again"). A `wait_ready` that times out names the latest
    reason.
  - How it tells: each copy's folder, `nodes/<n>`, holds an `os_boot` file with the OS boot id
    (`/proc/sys/kernel/random/boot_id`) once an open of that node has been ready with its heal
    done. Node processes that share one folder each keep their own. A first open, a missing,
    empty or unreadable id, and macOS or Windows all count as a host crash.
  - **Containers:** the boot id is the host kernel's, so restarting a container is the same boot.
    That is correct: the host kept the unsynced data.
  - **Known limits:** restoring a VM or disk snapshot, or network storage that drops its write
    cache without a reboot, keeps the boot id but loses data. Before starting a node on a
    restored snapshot, delete `nodes/<n>/os_boot` from its folder; it then waits for every copy.
  - **What is still open before `live_readd` is on by default** (#107's table). If one is hit
    with it on, this is what you see:
    - **A re-add shadow that is never promoted** (M3 exit): since #170 the owner gives it up
      after 30 min or 3 failed attempts and logs `live_readd_shadow_unpromoted` (see "A standby
      that never becomes a full copy" under `Timeouts::live_readd`); until then the partition
      keeps writing with its other copies. A shadow the owner has no link to is given up after
      its drop clock (10 s), with `move_shadow_unreachable` and then `move_given_up`.
    - **Flatten off the owner's thread** (storage): adoption's flatten runs on the owner's
      thread, so a re-add after a long drop can pause the owner's other partitions while it
      flattens.
    - **The WAL watchdog against a frozen process** (storage): how the watchdog treats a
      process that was frozen and resumed is not yet checked; treat a watchdog fault after a
      freeze as this case.
    - **Check B at adoption** (#121) and **the #81 failover row**: with automatic
      failover on, those paths are not yet proven together with live re-add.
    - **R4, the 512-partition walk**: the cost of many re-adds at once is not measured; expect
      pauses on a node with many partitions blipped together.

**Supervising a node process: exit 75 means "restart me"** (#81 V10). A node process whose
partitions were all promoted away while it was stopped comes back with a frozen grant, and
nothing at that boot lifts it. `rdb_node` checks for that about once a second. It exits **75**
(`EX_TEMPFAIL`) when its own `NodeStatus` has shown `replace_stopped` for 5 s, or its host has
faulted (`fault` is set), **and** no `partitions/` record in the control store names it owner,
in any lifecycle. A failed read of the control store keeps it up. Before it exits it prints
`rdb_node restart-wanted node=N reason=R` (`replace_stopped` or `host_faulted`) and logs
`rdb_node_restart_wanted`, then shuts down and prints `rdb_node stopped node=N` as usual.

- **Your supervisor restarts the process on exit 75**, on the same `--dir`, with the same
  flags. The new boot opens as a non-owner and the owners re-add it as a copy. Treat any
  other non-zero exit as a failure to report, not a restart to loop on.
- `lr` supervises nothing. `lr status` shows such a node as `stopped: restart wanted` (it reads
  the printed `restart-wanted` line, not the exit status), and
  `lr start N` is the restart.
- `rdb_node` asks `db.restart_wanted()`, so the rule above lives in one place, and an
  embedder asks the same.
- Exit 75 is for operators and scripts that run `rdb_node`. No supervisor in this repository
  restarts on it. An embedder that runs `Db` itself restarts in place, as below.

**Embedded restart** (#81). A process that runs `Db` itself, with no `rdb_node` and no
supervisor, restarts the node in place:

1. Poll `db.restart_wanted()` about once a second. It blocks, as `node_status` does, and
   keeps the 5 s hold between calls. It returns `Some(RestartReason::ReplaceStopped)` or
   `Some(RestartReason::HostFaulted)` by the rule above, and `None` when the control store
   cannot be read. With several nodes in one `Db`, it stays `None` while **any** of them owns
   a partition, so a frozen node beside an owning one waits until the owner's partitions move.
   Run one `Db` per node, so each restarts on its own.
2. On `Some`: call `db.shutdown()`, then `net.shutdown()`. **`Db::shutdown` does not stop the
   links**, because the `Db` does not own the `Net`: you attached it to the `Links`, and more
   than one `Db` may share them. Without `net.shutdown()` (or dropping every `Arc<Net>`, the
   `Links` included), the old boot keeps answering its peers' probes, they keep their route
   to it, and they never meet the new boot.
3. Drop the `Db`, the `Net` and the `Links`.
4. `Db::open` again on the same folder, with a fresh `Links` and a `Net` on the same address,
   at the next boot (`next_boot`). Retry the bind for a few seconds if the address is still
   held.
5. If the reopen fails, either exit the process non-zero and let your own supervisor (a
   container restart policy, say) restart it, or open again yourself. rDB does not restart a
   failed reopen for you, and SBX's gateway integration, which would need one of these, is
   not built yet.

**Ownership changes during cold startup.** In a single-partition database, the opening
owner may learn during its first heal that the serving placement moved to a different owner
of the same database and excludes this node. That heal stops and reports
`HealError::StartupOwnerMoved` before it sends any old-owner plan or fence. Keep the
opening node off the application ingress.

An embedder may opt in to one private startup reopen after verifying the exact upgraded
rDB build on all configured data members. Call `db.startup_rejoin_wanted()` after the
first heal fails. It checks that the current authenticated owner is serving the placement
that excludes this node. On the upgraded owner, a node status request from the excluded
copy confirms that its next boot will be newer than the boot recorded for its original seat. An
app-only observer still only reads status. After a successful check, shut down and release
the first `Db`, `Net` and `Links`. Open the same storage, member identity and address once
at a fresh boot. The current owner still has to catch up and promote that copy. Verify all
three regular copies and their durable positions before counting the deployment as fully
replicated.

The owner returns an optional boot receipt alongside the ordinary status reply. Older
peers still read the same status. A new caller requires the receipt for its own boot,
so an older owner cannot authorize the automatic reopen. Leave this feature off during a
mixed rollout or rollback. If this leaves a failed startup, use the ordinary same-store
node restart after the live owner logs `copy_left_out_until_restart` for the current
placement's excluded node and boot. Check placement again before restarting once.
`db.restart_wanted()` and the stock `rdb_node` supervisor rule above stay the same.

Drop before you reopen, so a node never has two `Db`s at once.

A peer sees every link to the old boot end, and its dials refused while nothing listens. When
the new boot's links come up it reads a boot it has not seen on them (`net_peer_booted`), and
the partitions' owners re-add the node as a regular copy. Nothing else in the process needs to
restart: the control store, the runtime and your app's own state stay as they are.

### When a host is lost: automatic failover

Start each node process with `rdb_node --failover` (`DbConfig::failover`). Then a lost host
does not need an operator. The design and the measurements are in ADR-rdb-0025.

**How long writes stop.** A partition stops taking writes for a while. How long depends on
what the lost host was to it. These are the expected times at the default settings:

| The lost host was the partition's | It ended (crash, `kill`) | It went silent (hang, pause) |
|---|---|---|
| owner | about 12 s | about 12 s |
| copy (secondary) | about 13.5 s | about 17 s |
| neither | no stop | no stop |

- **A crash: every partition takes writes again within 15 s.** That is the pass/fail bound.
- **A hang: about 17 s.** A silent host's sockets stay open, so the owner first waits to be
  sure the copy is gone, not just slow. 25 s is the hard ceiling.
- A loaded machine runs longer. One test run at load 47 took 13.7 s for a copy.
- `rdb_node --failover` prints these figures once at open, as `rdb_node failover bound_ms=...`.

**What your app sees during the stop.**

- A write that gets no answer in time is `UNKNOWN_OUTCOME` ("no answer in ..."). It was sent.
  It may still land. Ask `db.status` with the same request id, or `db.resend` it.
- `UNAVAILABLE` with "nothing was sent" is different. It comes only when the write could not
  be compiled in time, or the owner had no link at all. Nothing was written. Send it again as
  a new write.
- A read that gets no answer is `UNAVAILABLE`. A read changes nothing, so just retry.
- Keep retrying with a short pause. After a timeout, the `Db` reads the partition's owner
  again, so the next try goes to the new owner. You do not need to reopen anything.
- `db.wait_ready` and `db.readiness` follow the new owner the same way.

**A node that was lost and comes back.**

- **After a crash,** restart it on its own folder. It rejoins as a copy by itself. It does not
  get its partitions back. It can be made owner again by a later failover.
- **After a hang,** the node may wake up with its grant frozen. It then runs but can never
  lead. Restart it. `rdb_node` does this for you: it exits 75 for its supervisor (section 4,
  "Supervising a node process"). An embedded `Db` polls `db.restart_wanted()` about once a
  second. On `Some(RestartReason::ReplaceStopped)`, restart the `Db` and its `Net` in-process,
  as in "Embedded restart" above. Run one `Db` per node.

**Limits in this release.**

- **Two copies of one partition down: that partition stops taking writes.** The one copy
  left may be missing acknowledged writes, so it is never promoted. Other partitions fail
  over as usual. When writes return depends on which copy comes back:
  - The owner is alive and a copy returns: the owner adds it back, and writes return.
  - The owner is dead and the owner returns: writes stay stopped until its other copy is
    back too (#169, being fixed).
  - The owner is dead and a copy that is not the owner returns: it is not added back. The
    partition stays stopped until the owner returns (#177).
- **#169:** the second case above.
- **#177:** the third case above.
- **A hung node that wakes up stays frozen until it is restarted** (#168). See above.
- If a host hangs while it is the last reachable copy of a partition, and the partition's
  other copies are also down, restarting that host does not bring the partition back; it
  returns when one of its other copies returns. See #168 and #172.
- **Tested on one machine.** See "Docker run" below.

**Docker run (#176).** `scripts/docker-multihost.sh d1` runs five data nodes and three rEtcd
voters, each in its own container, on one host. It kills one data node at a time, back to
back, and restarts each one.

- **Run 2, without #171: failed.** The first kill passed: owner 6.7 s, copy 10.9 s, load 10.8.
  The next two did not. The node restarted after the first kill kept a frozen grant, so its
  copies did not count. Later failovers then stopped as `lone_survivor`. #171 fixes this.
- **Re-run with #171: passed.** All four back-to-back kills passed, and so did two voter
  restarts. Writes came back within 7.3 s for an owner's partitions and 10.6 s for a copy's.
  Each restarted node's frozen grant was cleared about 1 s after it restarted. Load was 2 to 3.

### Adding and removing a node

Call `admin::add_member` to add a data node and `admin::remove_member` to remove one. Each
checks membership first, then writes. `admin::add_node` and `admin::remove_node` write
without the check; do not call them from an app.

**Adding a node: add, restart the apps, rebalance.** In that order:

1. Add the node's record with `admin::add_member` (`rdb_dev`: `admin add-node --addr A
   --machine M`). It answers with the id it gave.
2. Start the node with that id, its certificate, and `--peers` naming nodes 1 to K with no
   gap, removed ids included (below).
3. Restart every app-only process (`rdb-server`, `rdb_dev`, or any process that runs no copy)
   with the new node in its `--nodes`. Such a process links only to the nodes it was started
   with, so until it restarts it cannot reach a partition the new node comes to own. A node's
   own embedded `Db` needs no restart: it admits the new node by itself.
4. Run `admin::rebalance` (`rdb_dev`: `admin rebalance`) to give the new node its copies.

`scripts/docker-multihost.sh` does steps 1 and 2 in `add` and step 4 in `rebalance`; its
sessions name the new node in `--nodes` from then on.

**What a remove does.** Removing node N marks its record removed. It is never deleted.
Every running node drops N from its members. `route` still knows N's app address.

**Ids are never reused.** The next node added gets an id above every id ever used, removed
ones included. A database has 8 ids for its whole life. Replacing a host means adding a new
node and removing the old one, and it uses an id.

**A removed node cannot come back.** Opening the database as a removed node is refused:
"node N was removed; ids are never reused". Start a new node instead.

**A removed node's own `Db` stops for good.** Once its node is removed, every `Db` call is
refused `INVALID_ARGUMENT`, with nothing sent: "node N was removed; ids are never reused:
this Db serves nothing again, and nothing was sent". Its host stops at the first call after
the removal, so poll `Db::removed()` or handle the refusal. The node logs
`members_own_node_removed`.

**How `rdb_node` exits.** `rdb_node` exits 0 when its node is removed while it runs, and asks
for no restart. It exits 2 when it is started as a node that is already removed. Under a
supervisor that restarts on failure, a removed node therefore exits 2 on each restart until
the supervisor gives up; with Docker's `--restart on-failure:3`, it is restarted 3 times and
then stays down.

**A removed id in `--peers` is skipped.** It is logged `start_peer_removed_skipped`, and
nothing dials it. It must still be listed: `--node` and `--peers` together must name nodes
1 to K with no gap, removed ids included, up to the highest id you name or `--node`. Ids above
that may be left out, live or removed, so a node started before a higher id was added can
restart with the `--peers` it had.

**One change at a time, and every node must answer.** Before it writes anything, the check
asks every live node for a fresh status, within the time you pass (`within`). Each must
answer and must have seen the latest membership change. If one does not, the change is
refused and names it. If that node is dead, name it in `unreachable_ok`. Upgrade that node
before you restart it: an older build cannot read the removed record and refuses to open.
The node you remove is asked too, so a stopped node can be removed only if you name it in
`unreachable_ok`.

**A remove is refused** when node N is already removed, is not a live member, would leave
fewer than 3 distinct machines, or still owns or holds a copy of a partition: "node N is still
pinned by partitions [...]: run admin drain N first, or, if node N is down, wait until its
copies are dropped (about Timeouts::unreachable_drop_after, or failover's promote) and run
this again".

**A late pin heals by itself.** A re-plan built before the remove and committed after it can
still name the removed node; the remove logs `remove_node_still_pinned`. Nothing is needed
from you, and running the remove again is refused because the node is already removed. Within
about 10 to 16 s the owner drops the removed node from those partitions. Writes to them may
pause until then, inside the 15 s lost-host bound.

**Getting back to 3 copies: `admin::rebalance`.** After a host is lost, failover keeps each
partition writable on the copies left, but nothing adds a copy on another node by itself. (A
restarted node still rejoins by itself.) Run `admin::rebalance(db, rt, store, &opts)`. It
first refills every partition below 3 copies onto a node that holds none of its copies, on a
machine none of them uses. Then it moves copies until no node holds more than one copy more
than another. A refill adds a copy; it never removes one, and the owner stays.

**Draining before a remove: `admin::drain`.** `admin::drain(db, rt, store, node)` moves every
copy off the node, promotes another owner for each partition it owned, and ends with a
rebalance, which refills to 3 copies. Then `admin::remove_member` can take the node out.

- **Drain works for a node whose `Db` runs in your process** (tested by M11, both rows
  `s80s4_drain_then_remove_keeps_three_copies_and_every_partition_writable_*`).
- **Drain does not work yet for a node run as `rdb_node` (#226).** The drain's freeze is not
  lifted, so about 5 s after it the node exits 75 (restart wanted, reason
  `replace_stopped`):
  - With no supervisor, the node stays down, and the remove refuses it as down.
  - With a supervisor, the node restarts and is re-added in the middle of the drain, and the
    drain fails.
- **To remove a node run as `rdb_node`, do not drain it.** Stop it, then remove it as a dead
  host, below: `admin::remove_member` with it in `unreachable_ok` (in `rdb_dev`,
  `admin remove-node N --unreachable-ok N`), then `admin::rebalance`. Its copies drop and
  refill as for a killed host (row 2,
  `s80s4_a_killed_node_is_removed_and_its_partitions_refill_to_three`). The cost: each
  partition it owned pauses writes for one failover, within the 15 s lost-host bound.

**Removing a host that died.** Drain is for a node that still runs: it needs the node to
answer. For a dead host:

1. Wait for failover. It moves ownership off the dead node, and the drop clock takes the dead
   node's copies out, within about 10 to 16 s. Until then the remove is refused with "...
   if node N is down, wait until its copies are dropped ... and run this again".
2. Call `admin::remove_member` with the dead node named in `unreachable_ok`.
3. Call `admin::rebalance`. It refills each partition the dead node held back to 3 copies.

Upgrade the dead node before you ever restart it. As a removed node it will not start anyway
(`rdb_node` exits 2).

**Reading the report.** `RebalanceReport::refilled` and `moved` list what was done.
`residuals` lists what is still not met, in plain words:

- `no_refill_target: ...: the budget ran out; run the rebalance again`: `max_moves` was
  reached. Run it again.
- `no_refill_target: ...: no ok node without a copy sits on an unused machine`: add a node on
  a new machine, then run it again.
- `no_refill_target: ...: node N is held as left out by partition P's owner ...; a restart of
  node N re-adds it`: **restart node N**, then run the rebalance again. This is the only case
  that needs a restart (#207).
- `no_live_handoff: ...`: a primary move that rebalance never runs; ownership stays where it
  is.
- `copy_not_run: ...`: a copy move the plan made but this run did not make, because the move
  budget ran out or it waits on a primary handoff listed above. Run the rebalance again; one
  that waits on a handoff stays until the owner moves by failover or drain.

**Upgrade the whole cluster first, apps included.** This is the same one-way, whole-cluster
upgrade as in "Known limits in this release" ("This build's upgrade is one-way ..."). The S4
protocol bump is one more reason for it.

### Fencing your own side effects

Your app may do things outside rDB for a partition it leads: start a container, upload a
snapshot. rDB fences its own writes. To fence yours, use the owner token.

- `db.ownership(partition)` returns `Some(Ownership)` while a node **in this process** leads the
  partition. It holds `token` (an `OwnerToken`: `generation`, then `owner_epoch`) and
  `remaining`, the time left on the node's write permission.
- `db.still_owner(partition, token)` is the test rDB makes before it admits a write
  (admission check 6), plus fences and faults, on the clock of the node that leads it. It sends
  no message. See "What `still_owner` promises" below.
- Both read only the nodes this `Db` runs. An app-only `Db` (no local nodes) always gets `None`
  and `false`. So call them in the process that runs the leading node.
- Both assume the effects they fence run **in that same process, on the same machine**: a
  partition's primary and the work it guards (for SBX, its sandbox) live together. If the node
  stops, that work stops with it and is moved elsewhere with the partition. An effect made by
  another process or machine is not covered by `still_owner`, only by the destination's fence.
- From **any** process, `db.route(group).token` (or `db.leader_of(partition).token`) is the
  token the partition's record names: the one its owner stamps (#84). In a node's process it
  can be a cached answer, kept while the control watch is open: a change of the record is
  seen once its watch event arrives (see `route`, below). Use it to see that a
  new owner took over (its token is higher), or to check what a destination holds. It is a hint
  read from rEtcd, never ownership: only `still_owner`, in the owner's process, says you may act.
- Compare tokens as a whole (`OwnerToken` is `Ord`). Never compare the epoch alone.

**What `still_owner` promises.** It mirrors admission check 6 (the grant's horizon and the
lineage), plus fences and faults, and nothing else. `ownership` follows the same rule.

- It turns false no later than check 6 stops admitting writes for that token. When time runs
  out, both stop at the same tick. After a fence (a frozen grant, a revoked epoch; a node fence
  or one scoped to the partition), it turns false before rDB admits another write. A fence
  stays false even if the node's clock is later stepped back. A fence at tick 0 also turns it
  false, though that fence's view still passes check 6 (its horizon saturates to the fence's
  own tick).
- If the node faults, it turns false before any caller is told of the fault, and stays false.
  A stopped or restarted node owns nothing until it leads again.
- While it is true, no other node can own the partition under this token or a higher one.
- It does **not** mean the partition takes writes. Checks 7 and 8 refuse writes while
  `still_owner` is true: a frozen queue (check 7, `PROTECTION_PAUSED`, or `RECOVERY_READ_ONLY`
  after a `ReadOnly` commit, which freezes the queue), an L1 pause (check 8,
  `PROTECTION_PAUSED`), or an L1 block for an operator (check 8,
  `DIVERGENCE_REQUIRES_OPERATOR`).
- After a cut-off with no promote, the node takes a new grant and the **same** token is owned
  again, as rDB writes again. After a promote, the old token is never owned again.

**The clock rule.** rDB's node stops writing at `E − ε − δ`, where `E` is its grant's expiry,
`ε` the clock error and `δ` = 100 ms. A new owner starts only after `E + ε + δ`. `remaining`
already counts that margin, so use it and add nothing. It is a lower bound: whole milliseconds
to the last tick that admits, so it reads 0 on that last tick.

1. Read the token with `ownership(partition)`.
2. Right before each irreversible effect, call `still_owner(partition, token)`. If the effect
   takes `d` to land, also require `remaining > d` (read `ownership` again for a fresh value).
3. Stamp the token on the effect.

**`still_owner` alone is not enough.** A process paused between the check and the effect (a GC
pause, a VM suspend) still acts late. rDB assumes its clock does not silently move on across a
suspend (ADR-rdb-0007 §4, assumption 2); an app's pause is outside that. So the
**destination** must fence too.

**The destination's fence.** Each destination keeps one fence record per partition (or per
workspace): the highest token registered. Two operations change or read it, and they must be
serialized against each other. Use one conditional write on the record, or one lock held across
the check and the effect.

- **Register** `U`. The new owner does this first, before it reads a snapshot to restore, before
  it sweeps, and before any effect. It raises the record to `U`. A record already at `U` is fine:
  the same token is regranted after a cut-off. A record above `U` means this owner is already
  replaced, so it stops.
- **Effect** at token `T`. Allowed only when `T` is at least the record. The check and the
  effect are one serialized step, so a register cannot land between them. An equal token is
  accepted. A lower one is refused.
- The record is durable and never goes down. A gateway or store restart keeps it.
- The record and the lock are **shared**: every machine's gateway for that workspace consults
  the same record and takes the same lock, the old owner's gateway as well as the new one's. A
  lock local to each machine does not stop an old owner on another machine: its gateway checks
  its own copy, which the new owner's register never raised.

Protection starts at the register, not at rDB's promote. Between the promote and the register,
the old owner's token still equals the record, and its effects are accepted. That is safe only
because the new owner restores and acts **after** its register.

- A key prefix or a label alone refuses nothing: a late writer just writes under its old prefix.
- **An owner token is not a credential.** rDB does not sign tokens. `OwnerToken`'s fields are
  public, so any code in the process can build one. A token guards against a stale owner, not
  a hostile caller. So a destination must take tokens only from your own processes, each
  stamping the token its `ownership` returned. A made-up high token would lock the real owner
  out.
- An effect whose destination cannot compare a token is not covered. `still_owner` narrows its
  window but cannot close it.

For a sandbox gateway (SBX), this section says what SBX **must build**. It does not describe
SBX today.

**Where SBX is today** (SBX master `287f4ee`, checked 2026-11-19, on the register, container
create and snapshot upload paths): **none of them registers or checks an rDB owner token**, and
a search of SBX's crates for `owner_token`, `OwnerToken` and `fence` found no owner-token fence
anywhere else. (It does find `complete_fenced` in `operation_manager.rs`, which checks an
operation lease token: a lease fence, not an owner fence.) So none of this fence is in place for
SBX yet, on one machine or across machines.
- Per-sandbox serialization is in-memory state in one gateway process, and on the sandbox create
  path (`create_sandbox` in `backend/docker_backend.rs`) it is not held across container
  creation. (The per-parent lock `ops_locks` is held
  across the ops-sibling create, `ensure_ops_container` in `docker.rs`.)
- Durable state is one SQLite file per gateway. Its OS advisory lock stops only a second gateway
  on the same host and file.
- The cross-host coordination found is S3 conditional-create locks for repository-wide backup
  work (`backup/locks.rs`: repository init and prune) and per-workspace purge tombstones. Those
  are not an ownership fence.
- An upload checks tombstones and snapshot divergence, not an owner token.

Until SBX builds the requirements below, rDB claims no fence for SBX. SBX's distributed-gateway
design (SBX PR 245, a draft as of 2026-11-19) is where they belong.

- **Requirement: one shared serialization and record per workspace.** SBX must use one lock and
  one highest-token record per workspace (one sandbox is one workspace). Every machine's gateway
  for that workspace consults the same pair: the old owner's gateway, on the old machine, as
  well as the new owner's. The register, each create and each upload check the record while
  holding that serialization. A lock local to each machine or process does not stop an old
  owner elsewhere. A conditional write on the shared record covers an effect the store itself
  checks, such as a snapshot upload. It does not cover a container create: the check and the
  create are two steps, so they need the shared lock held across both.
- Stamp the token on **every** side effect: each container (as a label) and each snapshot upload.
- **Snapshots.** The snapshot store's fence record must be per workspace, and an upload must be
  a conditional write that checks it. The new owner registers its token there before it
  restores.
- **Containers.** Container creation must be serialized with the register on the same record:
  take the sandbox's lock, check the token, create, release. A sweep alone
  is not enough. A stale owner can pass its check, pause, and create after the new owner's
  sweep found nothing, and that container would survive. With creation serialized, a stale
  create either lands before the register (and the sweep stops it) or is refused.
- After its register, the new owner stops any container of that workspace with a lower token.
  One sweep then suffices.
- **Not covered.** SBX must list each of its side effects whose destination cannot compare a
  token, and document each one as not covered by this fence. For those, `still_owner` narrows the
  window and nothing closes it.

What SBX's own acceptance tests must show, against the real stores: an effect at an equal token
is accepted; after a register of a higher token, a lower one is refused; that refusal holds after
a store or gateway restart; and a create paused between its check and its create, while a
register and sweep run, never leaves a container behind.

`rdb_node` logs `ownership_held` when its node starts leading a partition (with `token` and
`remaining_ms`) and `ownership_lapsed` when `still_owner` turns false for it.

### Ownership events: when to start and stop

Polling `still_owner` tells you the state now. To be told when it changes, subscribe:
`db.ownership_events()` returns an `OwnershipEvents` stream for every node in this process. It
has the receive calls of a `std::sync::mpsc::Receiver` (`recv`, `recv_timeout`, `try_recv`,
`iter`, `try_iter`). Each event names its `node`, `partition` and `token` (an `OwnerToken`).

| Event | What it means | What your app does |
|---|---|---|
| `Activated` | The node is the partition's writable primary and its data is readable there. | Start work. Stamp `token` on every side effect. |
| `Deactivating { deadline }` | The write permission is about to end. The node stops taking writes at `deadline` (an `Instant`) unless it is extended first. | Start no effect that cannot finish before `deadline`. Checkpoint. |
| `Activated` again, same token | The warning is withdrawn: the write permission was extended in time. | Resume. Nothing to rebuild. |
| `Deactivated` | The node no longer owns the partition under `token`. | Stop everything stamped with `token`. |

**When `Activated` comes.** Only when every one of these holds:

- the node is the partition's primary, and rDB admits writes there under `token`;
- the partition's data is readable (its generation is marked activated);
- its commit is not read-only, and its queue is open;
- more than the lead (1 s, below) is left before the write permission ends.

A read-only (capped) commit never sends `Activated`, however long it serves reads.

**The warning's lead.** `Deactivating` comes a fixed lead before the node's last write tick:

```text
lead = min(max_sample_age - 2 x clock_sample_period, grant / 4)
     = min(2000 - 2 x 500, 6000 / 4) = 1000 ms at the defaults
```

The subtraction stops at 0 rather than going negative, and `grant / 4` rounds down. The grant
term binds only for grants far shorter than the default. `rdb_api::DEACTIVATING_LEAD_MILLIS` is
the lead at the defaults (1000 ms). Why the clock settings: a node's write permission also ends
when its clock sample is older than `max_sample_age`, and it takes a new sample every
`clock_sample_period`. The second period is slack, so a sample up to one whole period late sends
**nothing**. If samples stop altogether, ownership really ends, and you get the full lead. An
rEtcd stall rDB rides out (2-3 s, then the renewal lands) also sends nothing. Use the `deadline`,
not your own guess: it already counts the clock margin from "The clock rule".

**A withdrawn warning.** When the node's write permission is extended after a `Deactivating`,
the node sends `Activated` again with the **same** token. Two things extend it: a renewal that
lands, or a fresh clock sample, which moves the permission's end out again with no renewal at
all (the end is the earlier of the grant's and the sample's, see the lead above). Either way the
warning is withdrawn: no other node owned the partition in between, so SBX may resume where it
was, with nothing to rebuild. The same holds after a `Deactivated` when the next `Activated`
carries the same token (a node cut off from rEtcd, with no promote, that took its grant back).
A real handover always comes with a **new, higher** token. Compare the whole token: a different token means a different
owner's term, and the destinations' fencing (below) is what keeps the old one out.

**When `Deactivated` comes.** At the first tick past the node's last write tick, on the node's
own timer. It does not wait for rEtcd to answer, so a node cut off from rEtcd still sends it on
time. It also comes at once on a fence, a promote, a node fault (on the turn the node faults,
and after `still_owner` already reads false) or a node stop (before its subscribers end, and
after `still_owner` already reads false). It gives no reason.

**Order.**

- On one node and partition: `Activated`, then `Deactivating`, then `Activated` again (same
  token) or `Deactivated`.
- A fence, a promote, a fault or a stop ends the term at once:
  - from `Activated`: `Deactivating` with a `deadline` that has already passed, then
    `Deactivated`;
  - from `Deactivating` (already warned): `Deactivated` only;
  - for a partition the node does not hold: nothing.
- Across nodes: after a promote, the old owner's `Deactivated` comes before the new owner's
  `Activated`. That order comes from the grant timing, not from delivery. Events from two
  processes can reach a third party in any order, so **the destinations must still fence**
  (below).

**Subscribing.**

- Each call makes a new subscriber. Its first events are the current state: `Activated` (or
  `Deactivating`) for each partition a node of this process owns now.
- The stream holds 4096 events. A subscriber that falls that far behind is **dropped**: its
  `recv` returns `Err` once it has handed out what it holds. A node of this process stopping,
  or the `Db` shutting down, ends every subscriber the same way. A `Db` that runs no node ends
  every stream at once.
- A node whose restart failed (`db.restart_failed(node)`) runs nothing, so it holds nothing and
  sends nothing. A stream leaves it out and stays open on the other nodes. If a later restart
  starts it, the node joins every stream still open, and its next stop ends them, as any
  node's stop does.
- A healthy owner sends nothing for as long as it stays healthy. Wait with `recv_timeout`, so
  the loop can see your own shutdown; a timeout changes nothing you hold.

**When the stream ends: stop and reset.** An ended stream cannot tell you what it missed. A
`Deactivated` may be among the lost events, and the next stream lists only what is held when it
starts; it has no end-of-list marker, so you cannot tell "not held any more" from "not listed
yet". So on `Err`:

1. Stop everything you started or warned about on the ended stream, as if each had sent
   `Deactivated`. Keep no work because the next stream has not mentioned it.
2. Wait a little (half a second below), unless you are shutting down, then subscribe again.
   What that stream lists, you start again.

On your own shutdown, `follow` below returns at once and stops nothing: work it started is still
running. Your shutdown stops it, with the rest of your app's work.

```rust
use rdb_api::{Db, OwnerToken, OwnershipEvent, PartitionId};
use std::collections::BTreeSet;
use std::sync::mpsc::RecvTimeoutError;
use std::time::{Duration, Instant};

/// What your app does on each event: start, wind down and stop its own work.
pub trait OnOwnership {
    fn start(&mut self, partition: PartitionId, token: OwnerToken);
    fn wind_down(&mut self, partition: PartitionId, token: OwnerToken, deadline: Instant);
    fn stop(&mut self, partition: PartitionId, token: OwnerToken);
    fn shutting_down(&self) -> bool;
}

/// How often a quiet stream checks for shutdown. A healthy owner can send nothing for hours.
pub const CHECK_EVERY: Duration = Duration::from_millis(100);
/// How long to wait after a stream ends before subscribing again.
pub const RESUBSCRIBE_AFTER: Duration = Duration::from_millis(500);

/// Follows `db`'s ownership events until `app` shuts down.
///
/// When a stream ends, nothing says what it missed: a `Deactivated` may be lost, and the next
/// stream's first events list only what is held then. So everything started or warned on the
/// ended stream is stopped first (stop and reset), and the next stream starts from scratch.
///
/// On shutdown it returns at once and stops nothing: what it started is still running, and the
/// caller stops it as part of shutting down.
pub fn follow(db: &Db, app: &mut impl OnOwnership) {
    // Every (partition, token) the current stream started or warned about, not yet stopped.
    let mut held = BTreeSet::new();
    while !app.shutting_down() {
        let events = db.ownership_events();
        loop {
            match events.recv_timeout(CHECK_EVERY) {
                Ok(OwnershipEvent::Activated {
                    partition, token, ..
                }) => {
                    held.insert((partition, token));
                    app.start(partition, token);
                }
                Ok(OwnershipEvent::Deactivating {
                    partition,
                    token,
                    deadline,
                    ..
                }) => {
                    held.insert((partition, token));
                    app.wind_down(partition, token, deadline);
                }
                Ok(OwnershipEvent::Deactivated {
                    partition, token, ..
                }) => {
                    held.remove(&(partition, token));
                    app.stop(partition, token);
                }
                // Quiet is healthy: keep everything held, and look at the shutdown flag.
                Err(RecvTimeoutError::Timeout) => {}
                // The stream ended.
                Err(RecvTimeoutError::Disconnected) => break,
            }
            if app.shutting_down() {
                return;
            }
        }
        // Stop and reset. Never keep work because the next stream does not mention it.
        for (partition, token) in std::mem::take(&mut held) {
            app.stop(partition, token);
        }
        // Wait before subscribing again (a `Db` that runs no node ends every stream at once).
        let until = Instant::now() + RESUBSCRIBE_AFTER;
        while !app.shutting_down() && Instant::now() < until {
            std::thread::sleep(CHECK_EVERY.min(until.saturating_duration_since(Instant::now())));
        }
    }
}
```

**Your duty: fence with the token.** The events tell you when to start and stop. They do not
stop a late effect: a process paused after `Deactivated` was sent still acts when it wakes. So
the destinations fence exactly as "The destination's fence" above says: stamp `token` on every
side effect, and each destination keeps the highest registered token and refuses a lower one.
An event changes nothing in that protocol; it only tells you when to run each step.

For SBX, subscribe once at start-up, then:

- **`Activated`, new token.** Register the token on the workspace's fence record first. Then
  restore, sweep containers with a lower token, and start work, stamping the token on each
  container and upload.
- **`Activated`, same token as before** (a withdrawn warning, or a regrant after a cut-off).
  Resume. Registering again is harmless: a record already at the token accepts it.
- **`Deactivating`.** Checkpoint, and start no container or upload that cannot finish before
  `deadline`.
- **`Deactivated`.** Stop the partition's containers with that token. Do not lower or clear the
  fence record: it never goes down, and the next owner raises it.
- **The stream ended.** Stop every partition's containers you started or warned about on it,
  as for `Deactivated`, then subscribe again. What the new stream lists, you start again.

### Which node owns a group: `route`

`db.route(group)` returns a `RouteInfo`: `partition`, `owner` and `token`, read from the
partition's control record, and the owner's app address, read from the owner's `nodes/{id}`
record. Use it to send a request to the right node.

- `route.app_address()` is where the owner's app takes forwarded requests. Each node registers
  its own at open: `NodeAddresses::app` (in `rdb_node`, `--app-addr A`), 1 to
  `rdb_api::MAX_APP_ADDR_LEN` (512) bytes, opaque to rDB, so a URL, `host:port` or anything
  your gateway dials works. rDB returns it byte for byte and never logs it, since it may
  carry a credential: its logs give only its length (`app_len`).
- Each open given an app address makes sure the node's record holds it before the node
  starts, so a node never leads a partition before its address is there. A record that
  already holds it is not written again, unless an earlier open's write may still be in
  flight (below). An open with no app address keeps the one stored before, unless such a
  write may still be in flight: then it is refused with `OpenError::Config`, and the next
  open must give the address the node should hold (below). **An address
  cannot be cleared:** no app address keeps it, and an empty one is refused. Only the app
  address is written; the node's declared address and machine never change.
- **A write whose answer was lost.** Before it writes, the open puts a small file,
  `app-addr-pending`, in its folder. It writes `app-addr-pending.new` first, then renames it;
  a crash before the rename can leave `app-addr-pending.new` behind, and the next write
  overwrites it. The file stays while the write's outcome is unknown: its answer was lost
  and the read back failed or showed no change, the open was dropped, or the process
  crashed. Such an open is refused, saying so, and nothing is started. The next open that
  finds the file writes its address even if the record already holds it, so the old write
  can no longer apply and never replaces the address of an open that succeeded.
  - The file counts by being there: one whose text is damaged works the same. One that is
    there but cannot be read refuses the open; make it readable and open again.
  - While the file is there, an open with no app address is refused.
    Open the node again with the address it should hold; that settles it, and later opens
    can leave the address out.
  - **A new or emptied folder fences.** A node folder with no data yet, new or emptied to
    rejoin, has lost any such file, so an earlier folder's write may still apply. Its open
    first writes another file, `app-addr-fence`, before the node's data is created, the same
    way: `app-addr-fence.new` first, then renamed (a crash before the rename can leave
    `app-addr-fence.new` behind, and the next such open overwrites it). The open then fences
    the record: given an app address, it writes that address even if the record already
    holds it, so the record then holds the address supplied; given none, it writes the
    record's own bytes back, which changes nothing in it but moves its revision on, so only
    then does the record keep the address it held. Either way no earlier write can apply
    after it. The file is removed only once the fence is
    written, so an open that fails after the node's data was created leaves it, and the next
    open on that folder fences too. You need not supply the address for this: an open with
    none fences on its own. Supply it only when an open refuses for `app-addr-pending`
    (above).
  - **Leave these files alone.** `app-addr-pending`, `app-addr-pending.new`,
    `app-addr-fence` and `app-addr-fence.new` are the only four files this writes in the
    folder, besides what an open already creates.
- An open is also refused, with nothing started, when the record changed after it read it,
  even to the same bytes. The declaration, another process that claims the node, or a
  delayed write of an earlier open of this node can change it, and the open cannot tell
  which.
- It is `None` when the owner registered none, or on a database made by `rdb_node --form`,
  which has no `nodes/` records, or when no read of that owner's record has succeeded yet in
  this `Db` (below). An app address on such a database is refused at open, and
  `rdb_node --form --app-addr` is refused while parsing.
- `route` keeps an owner's address for a second after a read that succeeds, then reads it
  again, so a node restarted with a new address is seen within about a second. Calls that
  need the same owner's address while it is being read wait for that read and take its
  answer, success or failure.
- A node's `Db` keeps the partition answer while its control watch is open, until the watch
  delivers a change to that partition or ends. It opens no new watch. An app-only `Db` (no
  local node) reads rEtcd on every call.
- **A failed address read does not fail `route` or `leader_of`** (SBX answer, 2026-11-20).
  When the owner's `nodes/{id}` read fails or does not answer in time, the answer still names
  the owner and token, with the last address a read of that owner returned in this `Db`,
  however old, or `None` if no read of it has succeeded yet. So the address can be stale.
  That is safe because the sender checks the receiver's TLS identity before it sends
  anything (below). The failure refreshes nothing, so the next call reads again at once. It
  is logged `db_route_app_addr_unreadable{node, reason, served}` (warn), where `served` is
  `last_good` or `none`.
- **How long a call can take.** At most two read timeouts (`Timeouts::read`) in all, however
  many calls run at once: one for the partition's record and one for the owner's address,
  waiting for another call's read of it included. A cached owner still needs its address
  read once its second is up, and that read can be slow or fail too: the call then answers
  as above, with the last good address.
- `db.partition_of(group)` names the group's partition without reading anything. The count is
  fixed when the database is formed (at most 512), by its declaration or by `rdb_node --form`, so a group stays in its partition, and
  every group of a partition moves with it, while the database has its original partitions:
  a partition that later splits can move a group to another partition (see the key map,
  above).
- `db.leader_of(partition)` is `route` by partition: what rEtcd's records say, from any
  process, cached the same way, so in a node's process a change is seen once its watch event
  arrives. A partition the database does not have is `INVALID_ARGUMENT`. It is not
  `db.owner_of(partition)`, which reads nothing and names the node this `Db` sends the
  partition's calls to; during a move the two can differ until this `Db` learns of it.
- A record this build cannot decode is `INCOMPATIBLE_VERSION` (retry `Quarantine`): a newer
  build may have written it, or it is damaged, and a retry cannot help. Run the build the
  nodes run, or a newer one. If the nodes' own build cannot read it either, it is damaged:
  stop sending that partition's calls, keep the store as it is, never edit the record by
  hand, and report it with the message. A partition record that cannot be read right now
  is `UNAVAILABLE`, and a later call can succeed; an owner's record that cannot be read right
  now is not an error (above).

- It is a **hint**. Ownership can move right after you read it. The token, checked by the
  destination, is what makes a late request harmless.

**The app address is only a dial hint** (SBX answer, 2026-11-20). The SBX gateway consumes
`route.app_address()` to forward a request to the owner's gateway. rDB does not bind the
address to the node, so the address alone proves nothing:

- rDB runs embedded in the app's process only. Its ports must not be reachable from sandbox
  or app networks.
- A gateway forwards to another gateway over its own mutual TLS, on the private network.
- **The sender** checks the receiver's TLS certificate identity against the route's owner
  node id (`route.owner`) before it sends any data or credentials. A wrong or stale address
  then fails the handshake, and nothing is sent.
- **The receiver** checks `db.still_owner(partition, token)` (#84) before it accepts
  forwarded data, so a request that reaches a former owner is refused. That check says only
  that the token is the present local authority for the partition, in the receiver's own
  process, at the moment of the check. It does not check the sender's TLS identity, and it
  says nothing about an effect that happens later: a pause after the check (a GC pause, a VM
  suspend) still needs the destination's token fence. See "`still_owner` alone is not
  enough" and "The destination's fence" under
  [Fencing your own side effects](#fencing-your-own-side-effects).

**Upgrading from an earlier build.** `NodeAddresses` gained `app`: add `app: None` to an
existing `NodeAddresses { listen, peers }`. That behaves as before, with no address write, only
on a settled folder: the node's data exists and the folder holds neither `app-addr-pending`
(pending debt) nor `app-addr-fence` (fence debt). On a new, wiped or owed folder (no data yet,
or `app-addr-fence` still there), an open with `app: None` writes the node's record: it CASes
the record's own bytes back at the revision it read (an own-bytes fence, above), so it keeps the
stored address but moves the revision on. An absent record is refused with `OpenError::Config`
before the fence (the node is not declared). The fence can be refused with
`OpenError::Control` (the record cannot be read, it changed after that check, or the fence's
outcome is unknown; open again). While `app-addr-pending` is there, it is refused with
`OpenError::Config` (above). `RouteInfo` is no longer
`Copy` (it owns the address): add `.clone()` where an answer is used after it moved, and
match it with `..`. It can no longer be built with a struct literal outside rDB, since the
address field is private: take it from `route` or `leader_of`. Its equality now includes the
address.

**No rollback after an app address is registered.** The first open with an app address
rewrites the node's record in a newer layout (2), which an earlier build cannot read: it
refuses to start on that store. No store of such a build is in use, so no rollback is
supported. To run an earlier build, start over:

- Declare a new database on a new, empty control store.
- Give every node a new, empty folder. Keeping the node folders while changing only the
  control store is refused (`Mismatch`): the folders belong to the old database.
- The old data is not carried over.
- Keep the old folders and the old store intact; do not delete them.

Never hand-edit a record in a live store.

**Try it.** `rdb_node` prints each event as
`rdb_node ownership-event node=N partition=P state=activated token=G.E` (with
`deadline_in_ms=D` for `deactivating`), and logs it as `ownership_event`. In rdb_dev,
`admin route G` prints `route group G partition P owner node N token G.E addr ADDRESS`
(`addr none` when the owner's record holds no address, or when no read of that owner's
address has succeeded yet in this `Db`, so `addr none` does not prove that none is recorded). The address is shown with each control character
and backslash escaped (`\r`, `\n`, `\u{1b}`, `\\`), and each Unicode line separator and bidi
control as a visible escape (`\u{2028}`, `\u{202e}`), so it stays on one line in its stored
order;
`RouteInfo::app_address` still returns the stored bytes.

### Scopes, groups, list and delete

Give request code a `ScopedDb`, never the `Db` (#147). A `ScopedDb` is one tenant's view: it
reaches that tenant's data and nothing else, whatever partition the data shares.

```rust,ignore
let scope = Scope::new(b"acme", Some(b"tenant-42"))?;    // app, optional sub-tenant
let tenant = async_db.scoped(scope);                     // hand this to request code
tenant.put(workspace, Bytes::from_static(b"doc"), value, None).await?;
let page = tenant.list(workspace, Bytes::new(), None, 100).await?;
tenant.delete_prefix(workspace, Bytes::new(), deadline).await?;
```

- **A scope** is an app (1–64 bytes) and an optional sub-tenant (1–64 bytes). Any byte is
  allowed. An empty part, or one over 64 bytes, is a `ScopeError`. A scope is a leaf: an
  app-level handle sees none of its sub-tenants' data. Open one handle per (app, sub).
- **A workspace** is a `u64` group inside a scope. Every call names one, and an object id inside
  it. No call takes a key, an `AffinityId` or a raw `RequestId`.
- The calls are `put`, `get`, `read`, `write`, `write_as`, `txn`, `txn_as`, `status`,
  `status_of`, `resend_within`, `list` and `delete_prefix`. Each answers what its `Db` call
  answers.

**How it is stored.** These bytes are permanent (SBX ADR 0039): renaming an app means moving its
data.

```text
S         = len(app) u8 | app | 0x00                          no sub-tenant
S         = len(app) u8 | app | 0x01 | len(sub) u8 | sub      with a sub-tenant
stored id = S || workspace u64 BE || id
affinity  = first 8 bytes BE of SHA-256("RDBSCOPE1" || S || workspace BE)
request   = APP_REQUEST_BIT | top-bit-cleared first 8 bytes BE of
            SHA-256("RDBREQ1" || S || workspace BE || n BE)
```

- No `S || workspace` is a prefix of another, so no key of one (scope, workspace) is a key of
  another. That is what isolates tenants. The affinity only places data: two workspaces that
  land on one partition, or on one affinity, still share no key.
- The affinity hashes the workspace, so one scope's workspaces spread over every partition.
  Never place by tenant alone: one tenant would become one hot partition.
- `write_as`, `txn_as` and `status` take the app's own request number `n`, per scope and
  workspace. Two scopes using the same `n` never meet. A request id from two scopes collides
  only on a 63-bit hash collision, about M²/2^64 for M live ids, and its effect is a status
  answer, never a value.
- `resend_within` and `status_of` take only a `ScopedSent`, which only a scope's own answers
  carry. Another scope's token is `INVALID_ARGUMENT`, and nothing is sent. A scoped answer's
  `PutOk.sent` holds no keys or values.

**Id budget.** Every scoped id is at most `MAX_SCOPED_ID` = 885 bytes, in every scope: 1,024
less the longest `S` (131 bytes) and the workspace (8). A longer id is `TOO_LARGE` with
`TooLarge { limit: ObjectId, size, max: MAX_SCOPED_ID }`. The budget does not move with the
scope's length.

**List.** `list(workspace, prefix, after, limit)` returns up to `limit` (at most `MAX_PAGE`)
objects whose id starts with `prefix`, after `after`: each `ObjectEntry { id, version, kind }`,
with `id` inside the scope. `next` is the last id when the page is full; pass it as `after`.

- An empty prefix lists the whole workspace. A workspace is the widest list: rDB keeps no list of
  a scope's workspaces. Keep your own index of workspaces to offboard a whole tenant.
- One object costs one seek, however many entries it holds. Records with no root, such as the
  chunks of an upload never published, are not listed.
- Each page is one read. Pages are not one snapshot.

**Delete.** `write(workspace, id, Change::Delete, expect)` deletes any kind of object.

- An object that fits one record is one call. Anything larger, including a document with
  upload chunks under it, is deleted in batches of up to 254 records: call again until
  `Ok(None)`. Between batches the object reads as valid or absent,
  never as damage: a map, set or list reads with fewer entries, and a blob reads as absent
  (its root goes first; the chunks left go in the next calls). A new object at that id never
  inherits old entries.
- `expect: Some(Expected::Version(v))` makes every batch conditional on the root's version.
  With no root left it is `ObjectAbsent`, even when only chunks remain, since they may be a
  later upload's: finish a blob's leftover chunks with `expect: None`.
  `Some(Expected::Absent)` is `INVALID_ARGUMENT`. Nothing stored answers `Ok(None)`.
- `delete_prefix(workspace, prefix, deadline)` deletes every object under `prefix`, upload
  chunks with no root included, and returns how many. **It is not atomic.** On an error,
  `PrefixDeleteError { deleted, error }` says how far it got; run it again to finish. An object
  created under the prefix while it runs may survive. So does a root committed, after its page
  was read, at an id that page listed with no root: that id's records are deleted only while
  it has no root. Any other conflict there is the error.
- Offboarding a tenant is one `delete_prefix(workspace, "")` per workspace in your index.

**What a scope does not stop.**

- A holder of the `Db` or the `AsyncDb` reaches every scope. In process, the boundary is the type
  you hand to request code.
- An app connected over a network link is not scoped by the node. **rDB's client and peer ports
  must never be reachable from sandbox or app networks.** Untrusted code reaches rDB only through
  your gateway. A node-side check of the certificate's app against the id is owed (#154).
  Until it lands, a node refuses a delete (`Change::Delete`, alone or in a `txn`) and a list
  from an app link not on its admin apps (`rdb_node --admin-apps`) with `INVALID_ARGUMENT`,
  and nothing is deleted or listed; admin apps and nodes still send both. #154 replaces that
  refusal with the scope check.
  rDB ships development and multihost-test config only: `docker/` (the `rdb-bf-node` image,
  whose Dockerfile `EXPOSE`s 7001-7004: the rEtcd voter's peer, client and gossip ports and its
  health port, which the voter binds to loopback only) and `scripts/docker-multihost.sh`, which
  runs voters and data nodes (peer port 7101) on one private Docker network and publishes no
  port to the host. Neither is a production deployment, so until #154 that boundary is the
  embedder's network policy.
  For SBX (checked 2026-11-22): no network control covers an rDB node listener yet. SBX's
  nftables rules block only sandboxes, whose outbound traffic is dropped except to the egress
  proxy. Those rules and SBX's ADR 0027 are SBX's internal documents, not public, so this page
  cannot link them. Nothing stops another holder of an app certificate on the network. The
  real control is #154 (open), the node-side check; until it lands, the refusal above of
  Delete and List from a non-admin app.
- `route`, `ownership` and ownership events return partition and node facts only, never a
  record.

**Try it.** `cargo run -p rdb-api --example scoped_db` writes `doc` in four scopes whose names
run into each other (`a`, `ab`, `a`+`b`, `a`+`c`) and prints each scope's value and list, then
deletes one scope's workspace and lists again. Only that scope's list changes.

## 5. Reopening your folder

Open the same folder against the same rEtcd with the same `Db::open` call. There is nothing
extra to do, after a clean `shutdown` or after the process was killed.

- **Every acknowledged write is there, with its value.** A `put` that returned `Ok` survives a
  kill and a reopen.
- **A write in flight when the process died may or may not be there.** Look it up by its request
  id with `status` after reopening; never assume either way.
- **The reopen repairs in the background.** `Db::open` returns once the nodes are started and the
  repair has begun. `wait_ready` waits for both and returns the repair's error if it failed.
  `db.heal_state()` shows where it stands: `NotNeeded` (a new folder), `Running`, `Handed` (done)
  or `Failed`.
- **One process opens a folder at a time.** A second open, in this process or another, is refused
  with `InUse`. The first is not disturbed.
- **Never run two copies of one folder at once.** The lock covers one directory only. A copy of
  the folder in another directory (a backup you restored beside it, say) opens against the same
  rEtcd without being refused. Run both and the writes of one are lost. Keep at most one copy
  open.
- **If node 1 restarts inside an open (`Db::restart_node`), writes stop for that open.** `wait_ready` then returns
  `ReadyError::Stopped`, and every refused `put` or `get` says the same next step: shut this `Db`
  down and open the folder again.
- **If rEtcd is down at open,** the open fails with `Control` within a few seconds (5 s on the
  dev host). Open again once rEtcd is back.
- Each open counts as one "reopen" of the folder's history. See the ceilings in section 7 for
  what that costs over many reopens.

### After a restart: did my write land?

To ask later, you need something saved before the process stopped. There are two ways.

- **Save the id before the send.** For a write you must be able to settle after a kill, choose
  its request id yourself. Build it with `rdb_api::app_request_id(n)` from your own number `n`
  (it returns `None` when `n` is 2^63 or more). Save the id, synced, then send with
  `db.put_as(id, ..)`, `db.txn_as(id, ..)` or `db.write_as(id, ..)` (`put_saved` below does it
  for a put). Never use an id twice. `put`, `txn` and `write` never use an id built this way,
  so you can mix them in one folder. The `_as` calls refuse any other id with
  `INVALID_ARGUMENT` and send nothing. A send refused before it went out, and `write_as`'s
  `Ok(None)` (the change came to nothing), say nothing about an earlier send under that id:
  ask `status`.
- **Save a request whose answer was not definitive, and only that.** That is any refusal with
  `no_mutation` false that hands the request back in `refused.request`, boxed: save
  `*request`. `UNKNOWN_OUTCOME` is the common one; `UNAVAILABLE` "went out of reach while this
  call waited ...; a write sent here may have applied" is another. That refusal has a second
  form, with `no_mutation` true, no request, and the words "this call writes nothing ... so
  nothing was applied": the owner went away before the write was sent. There is nothing to
  save; send the write again, as new, once the owner is back. A `TxnRequest`
  serializes with `serde_json` (in the `Cargo.toml` of section 2). Write it to a file and sync
  it (`File::sync_data`). **Delete it on any definitive answer**: `Ok`, or a refusal with
  `no_mutation` true. Never save a request after `Ok`: the ack floor (below) drops its answer
  once a later write is answered, and then asking can only say "read the object". So after a
  restart only unanswered requests remain. The owner keeps their answers too, with three
  limits: at most 8 unsettled writes per open, not across a restart of the owner, and not past
  the dedup retention. Past those, asking answers "read the object".
  A `put` builds its request inside `Db`, so a kill before any answer leaves nothing to save:
  use the first way for writes that must survive that.

With neither, a kill before any answer leaves nothing to ask about. Read the data with `get`.

**What a resend answers after the app restarts** depends on where the copies run:

| Mode | An app restart is | A saved request, resent, answers |
|---|---|---|
| Embedded (this page: `local` lists the nodes) | a reopen, so a new generation | `GENERATION_CHANGED`, with nothing applied by that send. Then ask `status` |
| Three processes ([`local-cluster.md`](local-cluster.md): `local` empty) | a new open in the **same** generation | its own answer, replayed (`Ok`); or `Ok` because it applied now, if it never reached the owner; or `STATUS_EXPIRED` if its answer was dropped. `GENERATION_CHANGED` only if a node process restarted meanwhile |

`did_it_land` below handles both. Rows
`m10_r357_the_guide_s_did_it_land_answers_an_embedded_app_after_its_reopen` (embedded) and
`m10_r357_the_guide_s_did_it_land_answers_an_app_restarted_over_the_links` (three processes) in
`crates/rdb-api/src/db/reopen_tests.rs` run it.

Then ask:

- **Ask `db.status(id, generation)`.** `Resolved` means it landed. Its `outcome` is
  `RecoveredApplied` when the answer comes from history kept across the reopen.
- **With three processes, after a node restart,** a resend answers `GENERATION_CHANGED`. Then
  `status`, with the generation it was sent in or with none, answers `Resolved` (outcome
  `RecoveredApplied`) for a write the new generation kept. Row
  `m10_r394_e2_a_write_carried_across_a_secondary_restart_is_resolved_by_status` runs it.
- **The second argument is the generation the request was sent under**: the request's
  `expected_generation`, or the `generation` of its answer. Pass `None` when you do not know it,
  as after `put_saved`. A request that landed still answers `Resolved`. Only the not-landed
  answers differ: without it, a record from an older generation that is gone answers `Unknown`
  instead of `Expired`.
- **`Unknown`, `Expired` and `STATUS_EXPIRED` are never proof that it did not land** (spec
  §8.1). `STATUS_EXPIRED` and `Expired` mean the answer was dropped. That happens when the app
  was answered for it earlier, when it was one of more than 8 unsettled writes of one open,
  when the owner restarted while it was unsettled, or when it is older than the dedup retention
  (`DbConfig::dedup_retention`, 24 h by default). The refusal's text says whose floor it is
  below: "below this open's ack floor", or "an earlier open of this client received an answer
  for it, or it stayed unsettled past the dedup retention". Either way, read the object: its
  value is the answer. Never send
  it as a new write on that refusal alone.
- **Ask only after `wait_ready` returns `Ok`.** After that, do not keep asking: decide with
  `get`, or give up and report it. A request of the current open still in flight can answer
  `Unknown` until it publishes. Ask again a few times within a few seconds at most. Never poll
  `status` forever.
- **After `GENERATION_CHANGED`, a `NotKnown` that stays means: read the object.** `did_it_land`
  then asks `status` about the first send. A write the new generation kept answers `Yes`, as
  above. If it still answers `NotKnown` after a few asks over a few seconds, the write was cut
  off or is not known, and asking more will not settle it. Read the object: its value is the
  answer. Never send the request as a new write.

`crates/rdb-pilot/examples/did_it_land.rs` holds this code and is built with the workspace.

```rust
use std::error::Error;
use std::fs::File;
use std::io::Write;

use rdb_api::{
    app_request_id, ApiError, Db, ErrorKind, Generation, PutOk, RequestId, TxnRequest, TxnStatus,
};

/// A put you can look up after a kill: its id is saved, synced, before it is sent.
/// `n` is your own number for it, used once; the id is `app_request_id(n)`.
fn put_saved(
    db: &Db,
    ids: &mut File,
    n: u64,
    object: &[u8],
    value: &[u8],
) -> Result<PutOk, Box<dyn Error>> {
    let id = app_request_id(n).ok_or("n must be below 2^63")?;
    writeln!(ids, "{}", id.0)?;
    ids.sync_data()?;
    Ok(db
        .put_as(id, object, value, None)
        .map_err(|refused| refused.error)?)
}

/// What became of a saved request, and what the app does next.
#[derive(Debug, PartialEq, Eq)]
enum Landed {
    /// It landed. Delete the saved copy.
    Yes,
    /// An answer for it came earlier, or it is too old to settle. Not proof either way: read
    /// the object to see its value, then delete the saved copy.
    ReadTheObject,
    /// Not known yet, which is not proof that it did not land: ask again in a few seconds, or
    /// read the object. Never send it as a new write.
    NotKnown,
}

/// What became of request `id`. `sent_in`: the generation it was sent under, when you know it.
fn landed(db: &Db, id: RequestId, sent_in: Option<Generation>) -> Result<Landed, ApiError> {
    Ok(match db.status(id, sent_in)? {
        TxnStatus::Resolved(_) => Landed::Yes,
        TxnStatus::Expired => Landed::ReadTheObject,
        TxnStatus::Unknown | TxnStatus::Unresolved { .. } => Landed::NotKnown,
    })
}

/// The same question for a request saved because its answer was not definitive:
/// `refused.request` of an `UNKNOWN_OUTCOME`. `Err`: this resend was refused for another
/// reason (`UNAVAILABLE`, say); its text says when to ask again.
fn did_it_land(db: &Db, saved: TxnRequest) -> Result<Landed, ApiError> {
    let (id, sent_in) = (saved.identity.request, saved.expected_generation);
    let refused = match db.resend(saved) {
        Ok(_) => return Ok(Landed::Yes), // applied now, or its answer replayed
        Err(refused) => refused.error,
    };
    match refused.kind {
        // Its answer was dropped: answered earlier, or too old. This resend applied nothing.
        ErrorKind::StatusExpired => Ok(Landed::ReadTheObject),
        // An embedded folder was reopened: this send applied nothing; ask about the first one.
        ErrorKind::GenerationChanged => landed(db, id, sent_in),
        _ => Err(refused),
    }
}
```

### How many writes a partition takes: the dedup window

rDB keeps each write's answer for a while, so a resend of the same request replays it instead
of applying twice, and `status` can answer. That store is capped. Two `DbConfig` options set
it:

- `dedup_retention`: how long an answer is kept. Default 24 h (`None`). This is a supported app
  option.
- `dedup_cap`: how many answers are kept at once. Default and maximum 65,536.

So a partition sustains about `cap / retention` writes per second:

| `dedup_retention` | Sustained writes/s |
|---|---|
| 24 h (default) | 0.76 |
| 1 h | 18 |
| 10 min | 109 |

- **Bursts are free.** A burst may use the whole cap at once.
- **You are warned before the cap is full.** The owner logs `dedup_cap_high` (warn) once when a
  partition's kept answers reach 80% of the cap, and `dedup_cap_full` (warn) once when they
  reach the cap. Each line has `node`, `partition`, `len`, `cap`, `retention_ms` and, when
  known, `frees_in_ms` (the earliest an answer frees). Each is logged again only after the count
  falls 5% of the cap (at least one answer) below its mark, so a count sitting on a mark does
  not log on every write.
- **`Db::node_status` shows how full it is:** `lengths.dedup` (kept answers) beside
  `lengths.dedup_cap` (the cap), on the owner. A node holding no answers reports 0 for both.
- **A full cap answers `OVERLOADED`.** Its `retry_after` (on `ApiError`, also in the message)
  is the earliest time an entry frees. Wait at least that long before you send again. It is
  left out when no time is known.
- **The cost of a shorter window:** a resend or `status` query made after it can no longer be
  settled. A resend is then treated as a new request.
- **Memory:** about 1.8 KB per kept answer, so about 114 MB per partition when the cap is full
  (measured on a debug build).
- **After a reopen,** old answers free on their original schedule, not a full window after the
  reopen. One exception: after a crash or kill, writes from the last mark period before it (up
  to 60 s at defaults) count against the cap for one retention after the reopen. A clean quit
  (`Db::shutdown`, or dropping the `Db`) does not have this cost.

**The ack floor lifts that limit (`DbConfig::ack_floor`, on by default).** Each write tells the
owner which earlier writes of this open already have their answer, and the owner drops those
answers. An open writing steadily then holds about two entries (its newest answer and its
floor), so the table above no longer limits it.

- **It keeps up to 8 writes whose outcome is unknown**, so `status` or a resend can still
  settle them. The ninth drops the oldest, which then answers `STATUS_EXPIRED`.
- **A dropped answer answers `STATUS_EXPIRED`** on a resend; that resend applies nothing. It is
  never proof that the write did not run: read the object to see its value. `status` with its
  generation says `Expired`; with none, `Unknown`.
- **A write is never applied twice.** A resend of a write that was answered, even `Ok`, answers
  `STATUS_EXPIRED` once its answer was dropped. After the owner restarts, a kept write that never
  applied answers `STATUS_EXPIRED` too: read the object.
- **Ids you choose (`put_as`, `txn_as`, `write_as`) get no relief.** The table above applies.
- **A cap below 3 is refused at open.** The floor and the newest answer would fill it.
- `ack_floor: false` keeps every answer for the retention, as before.

### How much history a partition keeps

Each copy keeps the history it applied, so a copy that was down can catch up record by record.
A duty trims it about once a second. Two `DbConfig` options set how much is kept:

- `history_keep`: how long each copy keeps history, at least. Default 30 min (`None`). A copy
  down for longer may be rebuilt from a snapshot instead.
- `history_budget_bytes`: the most history each copy keeps. Default 20 GiB (`None`). It is a
  hard cap: it trims past a copy that has not acknowledged, and past a snapshot transfer, which
  then starts again (`history_budget_overran_pin`).

A copy keeps more than `history_keep` while something still needs it: a copy that has not
acknowledged, a snapshot transfer, a recovery, or an answered inventory (at most 10 minutes).
After a failover the new primary also trims nothing past its copies until each has
acknowledged, or `max(history_keep, 10 minutes)` has passed. Before a partition's first trim, a
copy that never acks holds history until the history budget (`history_budget_bytes`, default
20 GiB) is reached; after that, a grace that expires releases it.

### Returning trimmed History disk space

On Unix, set `DbConfig.storage.history_reclaim_max_sst_bytes` or start each local
`rdb_node` with `--history-reclaim-max-sst-bytes N` to enable background reclamation.
The default is off. Choose the input estimate ceiling in bytes per member. It
includes all current History SST sizes and the configured memtable allowance,
because RocksDB can also touch files that overlap the range. A member requires
that estimate plus 256 MiB free before it starts.

Each participating member uses its own WAL-durable History floor and compacts
only the expired prefix in the History column family. It starts at most one job
per store on a separate thread, considers another job at least 30 seconds later,
and yields before admission if another flush, compaction, foreground write, or
a snapshot older than the trim is present. The host also checks its recovery
and transfer state before handing off a job. Existing History retention and
quorum rules still apply. Startup reevaluates durable floors and orderly close
waits for an admitted job to exit.

`history_reclaim_completed` reports the estimated input, file sizes and elapsed
time. An estimate above the configured ceiling, insufficient space, a busy
store, or absence of enough fully expired table bytes can delay reclamation.
The ceiling is an estimate at admission. It does not reserve disk or impose a
latency limit on concurrent foreground I/O. The worker does not reclaim
workspace versions, file chunks, request receipts, or other column families.

### When writes pause

Writes can pause without any error in your code. Most pauses end by themselves, and none
loses data. A write made meanwhile is refused.

**What happened to the write is in `refused.error.no_mutation`, not in the refusal's name.** This
is about a refused write. `db.wait_durable(..)` is not a write and has no earlier send: its `Err`
always has `no_mutation` false, and that says nothing about the write it was asked about. Settle
the write from the write's own answer. There is nothing to resend.

- **`no_mutation` true:** this send wrote nothing, and no earlier send exists: a first send of
  a new write. Send it again as a **new** write (`db.put`, `db.txn` or `db.write`), not with
  `db.resend`. The ack floor counts this refusal as settled: once a later write is answered, a
  resend of it answers `STATUS_EXPIRED` and applies nothing, so the write is lost.
- **`no_mutation` false:** an earlier send of this request may have applied. This is always the
  case for a resend, whatever the refusal. Send the **same** request again with
  `db.resend(..)` (the request is in `refused.request`), or ask `db.status(..)`. Never send it
  as a new write under a new id: it could apply twice.
- **`GENERATION_CHANGED` is the exception:** never replay it as it is. A resend is refused
  the same way, so ask `db.status(..)` with its request id whether an earlier send applied it.

What each refusal means, and when to retry. How to retry follows `no_mutation`, as above: a
first send refused with it true goes again as a new write, and anything else as a resend.

| Refusal | Why | When to retry |
|---|---|---|
| `PROTECTION_PAUSED` | The owner holds new writes until a copy confirms the older ones. | After a short wait. `db.node_status()` shows what writes wait on. |
| `LEASE_EXPIRED` | The owner's permission to write ran out. An owner cut off from rEtcd keeps writing on the grant it holds until that grant runs out, about 5.9 s after its last renewal with the default 6 s grant. From then it answers this until it reaches rEtcd again and holds a new grant. | After `db.wait_ready(..)`. |
| `NOT_PRIMARY` | This node no longer owns the partition: a promote moved it. The refusal names the new owner (`hint`). `no_mutation` is true: nothing was written. | At once. The `Db` tries to re-read the owner on this answer (see the barrier notes below for when it does not); the retry goes to the new one once a re-read succeeds. |
| `TOO_LARGE` | The call is over a fixed size limit: an object id, a key, a value, a whole write, a change's ops or a blob chunk. Nothing was sent. `refused.error.too_large()` names the limit, the size and the maximum ([Size limits](#size-limits)). | Never as it is. Make it smaller, and send it as a new write. |
| `DURABILITY_UNCONFIRMED` | `db.wait_durable(..)` ended without confirming the position. When the owner answers it, either a regular copy has not proved it, and the message names the copies still owed; or every copy proved it but the owner's grant stopped admitting before it could answer `Ok`, and the message says so, names no copy, and says to read back, since a newer owner may have replaced it. When the owner does not answer at all, the `Db` gives up a second after `timeout` with "no barrier answer from the owner", and cannot name the copies. It says nothing about the write. | Call `db.wait_durable(..)` again, or fold it into the next barrier. Nothing to resend. |
| `GENERATION_CHANGED` | A node restarted and the generation moved on. This send wrote nothing. | At once. If it was sent before, ask `db.status(..)` first whether an earlier send applied it. |
| `UNKNOWN_OUTCOME` | No outcome yet. Two ways: **after 2 s**, the owner applied the write but no second copy confirmed it (`POST_APPLY_DEADLINE_MILLIS`), and later writes pause (`PROTECTION_PAUSED`) until it resolves; or, **at the call's deadline**, no answer came at all (a put: `Timeouts::put`, 5 s; a txn: its own deadline, up to 30 s). | Ask `db.status(..)`, or resend the same request. |
| `UNAVAILABLE`, "went out of reach ...; a write sent here may have applied" | The owner's process stopped after the write was sent (`no_mutation` false). | Once it is back: `db.resend(..)` the request, or ask `db.status(..)`. |
| `UNAVAILABLE`, "went out of reach ...; this call writes nothing" | It stopped before the write was sent, or under a read or status look (`no_mutation` true). | Once it is back, as a new write. |
| `UNAVAILABLE`, "is not reachable ... nothing was sent" | No link to the owner. A read is refused this way after 1 s (`Timeouts::read`). | After a few seconds. |
| `UNAVAILABLE`, "generation N of partition P on node 1 is not yet marked activated in the open counter; nothing was sent" | The owner moved to a new generation and has not yet heard that rEtcd records it. It sends no write until then. `no_mutation` is true on a first send. Seen after a copy is killed or started. | After a few seconds. It clears by itself. |
| `RECOVERY_READ_ONLY`, "copy N on node M is being rebuilt from a snapshot: K entries (B MiB) sent in T s; writes resume when it is caught up" | Read-only while a copy is rebuilt. The cause comes in three steps. First, the history was trimmed. Second, a copy was down for longer than the trimmed history covers, so it cannot catch up record by record. Third, the owner died, and the one copy left cannot take writes alone. That copy owns the partition read-only and sends the other copy a snapshot. `retry` is `RetryAfterRecovery`, `no_mutation` is true, and `retry_after` is 5 s. Reads keep working. History is trimmed by each copy's retention duty ("How much history a partition keeps"). | Every 5 s (`retry_after`), as a new write. **The 5 s is a poll hint, not an estimate:** it is the soonest to ask again, not when the rebuild ends. The numbers in the message show progress. Once the copy has caught up the message says so ("copy N on node M is caught up; writes resume when the owner re-plans with it"), and writes return when the owner's next re-plan counts it, within about 3 s. |

`db.node_status()` answers for partition 1. `db.node_status_in(partition)` is the same answer for
any partition, in node order, with a node that does not answer left out. Use it to read a
partition's `committed_without`. A partition the database does not have is `INVALID_ARGUMENT`.

Both ask only the nodes this process runs. **An app-only `Db` runs none, so both return an empty
list there, every time.** That does not mean the database has no nodes, and it says nothing about
a partition's note. In a `Db` that runs nodes, an empty list means none of them answered.

`committed_without` is `Known` only on the partition's owner. Any other node answers `Unknown`,
which never means "no note": read it from a process that runs the owner.

**To know a write is on disk, use `db.wait_durable(group, (generation, seq), timeout)`** with the
`generation` and `seq` of a `PutOk`. It makes every regular copy sync and answers `Ok` when all
have. `Ok` proves every record in the current history at or below that position, and says nothing
about a record a recovery cut. After `GENERATION_CHANGED`, read back. To know a set of keys is
durable, finish a pass only when each key's read `generation`, each rewrite's `PutOk.generation`
and the marker's `PutOk.generation` are equal and the barrier on the marker answers `Ok`, and
reject any read with `recovery_mode` true. A read reports the generation its node adopted. A
generation mismatch, or any error from the barrier, starts the pass again; how many passes that
takes is not fixed. This comparison is not a fence. A barrier never holds up a write.

Some limits of what a barrier's error can tell you:

- **A copy whose fsync failed shows only as owed.** The copy proves nothing, and the barrier ends
  at its timeout naming that copy. Why its sync failed is in that copy's node log, not in the
  error.
- **A promote that drops the owner ends the owner's barriers only once the owner hears of it.**
  The dropped owner is fenced and reads the new owner from rEtcd; from then its barriers end in
  `GENERATION_CHANGED`. An owner cut off from rEtcd cannot read it: it gives no `Ok` once its
  grant stops admitting, and its barriers end at their timeout.
- **A node that no longer owns the partition refuses a new barrier** with `LEASE_EXPIRED`, or
  `NOT_PRIMARY` naming the new owner once it has read it. On both, the `Db` tries to re-read the
  owner from rEtcd. That re-read is best effort: at most once per partition every 250 ms, so
  one inside that gap is skipped; it can fail or time out; and a `Db` that runs every node
  itself has a fixed route and never re-reads. The route changes only after a re-read that
  succeeds, so only then does the next call go to the new owner. Until then it reaches the
  same node and is refused again.

A copy that stops answering ends a barrier in `DURABILITY_UNCONFIRMED` at its timeout if that comes
before the copy is dropped. With a timeout under the drop time, expect that, not
`GENERATION_CHANGED`, and treat either as "read back".

Two clocks decide when a copy is dropped:

| Clock | Default | Set by | Applies to |
|---|---|---|---|
| `Timeouts::unreachable_drop_after` | 10 s | `DbConfig::timeouts`, or `rdb_node --unreachable-drop-after-ms` | The owner has no link to a copy, because its process died or its links are cut. An idle partition drops it too. |
| `PEER_DROP_AFTER_MILLIS` | 10 s | Fixed | A copy that is still linked but holds writes up. |

`Timeouts::unreachable_drop_after` under 2,000 ms is refused at open with `OpenError::Config`.
Set it to the same value on every node. A lower value pauses writes for less when a node dies,
but a restart or link loss longer than the value drops the copy from every partition that owner
holds, and that copy comes back only when its node restarts, unless `Timeouts::live_readd` is
on (below).

**`Timeouts::live_readd`: a dropped copy comes back without a restart.** Off by default. Turn
it on with `DbConfig::timeouts`, or `rdb_node --live-readd`, on each node process; each reads
its own, as an owner, to re-add a copy it dropped. A returning copy follows the setting of the
owner that re-adds it, not its own (see below). With it on, a copy the owner dropped on one of the two clocks
above comes back by itself once its link is back:

- **When.** The unreachable clock fired, or the paused clock fired after the owner saw the
  copy's link go down. A copy that stayed linked while it held writes up (a slow disk, say)
  still needs a restart. So does a copy dropped by an operator, a move or a promote, and any
  copy an owner finds left out after the owner itself restarted.
- **How.** The copy's link must stay up for 5 s on one connection (a reconnect starts the 5 s
  again). Then the owner asks the copy for its state. If it answers with no fault, the owner
  adds it back at the process it still runs, as a standby that catches up while writes go on,
  then as a full copy. Nothing is restarted: the copy's process is the same one.
- **What stops it.** The partition being read-only, a re-plan, `admin rebuild` or a move under
  way, or no free slot: the owner logs `live_readd_refused` once with the reason, and tries
  again once that clears. A copy that does not answer (`live_readd_unanswered`), answers with a
  fault, or is not taken (`live_readd_not_planned`) waits another 5 s. Each drop gets one
  re-add: if that re-add fails, the copy stays out until its node restarts.
- **A standby that never becomes a full copy.** If the re-added standby is still not a full
  copy 30 min after it was added back, or 3 attempts to make it one fail, the owner gives it
  up. It logs `live_readd_shadow_unpromoted` (warn) once, naming the copy (`shadow`), how long
  it waited (`held_ms`), the failed attempts (`blocks`), how far it got (`acked`) and why
  (`reason`: `clock` or `blocks`). The copy stays out until its node restarts.
- **Restart warning.** While a return can still come, the owner does not log
  `copy_left_out_until_restart`. Once the copy's link has stayed down for
  `Timeouts::unreachable_drop_after` again, it does, naming the node.
- **Mixed builds.** This build speaks the wire version in `PROTOCOL_VERSION` (14 at this commit:
  10 brought these guards, 11 issue #61's snapshot wire, 12 #147 and #148's delete and list, 13
  #244's membership revision and refill call, and 14 #238's possible-loss ack, status and restored holdings), whether or not this setting is on. A
  build before these guards speaks 9, even one that has this setting, and builds at 10 through 13
  lack one or more later changes. Protocol 13 lacks the possible-loss call, answer, and status fields. A build at another version and this one refuse each other when they
  connect, each logging `net_handshake_refused` with both versions. So an older node is never
  added back live, and it cannot link at all. The same holds for an app process with no copy
  (`--nodes`): an app at an older version is refused by nodes at 14. To upgrade: stop every
  node and every app process that links to them, upgrade them all, start the nodes, then the
  apps. A rolling upgrade, with processes at different versions, does not link.
- **Mixed settings.** The owner's setting decides. It travels with the landing, so a copy
  whose node has the setting off is still protected when an owner with it on adds it back. A
  copy whose owner has it off is not re-added live, so its own setting does not matter. Set it
  the same on every node anyway, so a partition behaves the same whichever node owns it
  (ADR-rdb-0009 section 7).
- **Default off.** The wire guard is now in place. The setting still stays off by default
  until the 512-partition acceptance run passes.

`did_it_land` above does the "ask" part. A request that may have applied (`no_mutation` false)
is resent unchanged until it lands or is answered, once the pause ends. A write that wrote
nothing (`no_mutation` true) is sent again as a new write; it lands once the pause ends.

**Limit a retry loop by time, not by count.** With three processes, a write whose owner link
is down first asks rEtcd who owns the partition now, and waits up to `Timeouts::read` (1 s)
for that answer. With rEtcd down too, each refused `put` took about 0.8 s. A loop of 2,000
retries then runs for about 27 minutes and looks like a hang. Stop retrying a set time after
the first refusal.

While the whole rEtcd is down, each `LEASE_EXPIRED` also makes the `Db` ask rEtcd who owns
the partition. That is at most one ask every 250 ms, and each can wait up to the 1 s read
timeout.

Measured with three processes on the dev host (local-cluster.md section 5 has the walk), an
app writing all the time:

| Event | Writes refused for | Refusals seen, in order |
|---|---|---|
| A secondary killed and left down for 60 s | 15.4 s, then writes resumed **with the copy still down** | `PROTECTION_PAUSED`, `LEASE_EXPIRED`, `PROTECTION_PAUSED` |
| A secondary restarted (`lr restart 2`) | 8.6 s (older build, see below) | `UNKNOWN_OUTCOME`, `LEASE_EXPIRED`, `GENERATION_CHANGED`, `PROTECTION_PAUSED` |
| The owner restarted (`lr restart 1`) | 3.6 s | `UNAVAILABLE` (went out of reach, either form), `PROTECTION_PAUSED` |

Every acknowledged write read back afterwards (28,734, 6,217 and 13,644 of them, 0 missing).
One run each, on a busy host: treat the times as rough.

The 8.6 s was measured before a restarted secondary came back as a standby. A secondary
restart with all three copies up now pauses writes for about 0.2 s (the bullet below).

A later walk killed node 2 and started it 20 s later. The kill showed `PROTECTION_PAUSED`,
`LEASE_EXPIRED`, `UNAVAILABLE` "not yet marked activated", `PROTECTION_PAUSED`. The start gave
two more short pauses (2.2 s and 1.6 s), each `LEASE_EXPIRED` then the same `UNAVAILABLE`.
31,428 of 31,428 acknowledged writes read back.

- **A copy falls behind or stops answering.** After a short time (about 3 s), node 1 pauses
  new writes. They resume once that copy catches up, or once rDB stops waiting for it: in the
  walk, 15 s after the kill, while the copy stayed down.
- **A copy cut off long enough to be dropped stays out after the link heals,** with
  `Timeouts::live_readd` off, the default (with it on, see that setting above). That is the
  copy rDB stopped waiting for, in the bullet above. Writes keep working on the other two
  copies. Healing the link alone does not add it back. Restart that node: `lr restart N` with
  three processes, or `db.restart_node(NodeId(N))` embedded. It comes back as a standby first,
  then as a full copy.
  The same goes for a copy that drops while nothing is being written: rDB no longer waits for a
  write to pause before it stops waiting for an unreachable copy. The owner logs
  `copy_left_out_until_restart` once, naming the node. **Restart the left-out node after the
  owner is up:** an owner that restarted relearns who is left out from the live boot it sees
  (`left_out_restored`), so a node that restarted before that needs one more restart.
- **A restarted copy waits about 5 s before it counts again.** Once it has caught up, it must
  stay within 250 ms of the owner for 5 s in a row before writes resume (`resume_hold_millis`
  and `resume_lag_millis`). Falling behind again restarts the 5 s. That wait was most of the
  3.6 to 8.6 s restart pauses above; opening the node's store takes only 37 to 55 ms. The
  first resume after an open skips the wait. An app cannot change these times in this release.
  A secondary restarted with all three copies up no longer makes writes wait this way: see the
  next bullet.
- **A secondary restarts while all three copies are up.** It comes back as a standby first. A
  standby does not count as a copy, so writes go on with the other two. Writes pause about
  0.2 s, or about 2 s twice if its data was wiped. Then it is a full copy again.
- **The owner is cut off from rEtcd.** While it is cut, it answers `LEASE_EXPIRED`. On that
  answer the `Db` re-reads who owns the partition, at most once every 250 ms. So it follows a
  promote made elsewhere, and your retries go to the new owner once a re-read succeeds.
- **The cut ends after a promote.** The old owner is now fenced. It reads the owner record
  and answers `NOT_PRIMARY` naming the new owner (`hint`), with `no_mutation` true: this send
  wrote nothing. A first send goes again as a new write; a resend, whose answer has
  `no_mutation` false, goes again as a resend. Its log shows `host_owner_learned`.
- **The old owner starts again after a promote.** It is added back automatically, as a
  standby first.
- **A copy cut off across two or more reopens with no writes in between.** When it is back, it
  catches up by itself, as a copy behind one reopen does:
  - It links each generation it missed onto the data it holds, and takes the writes it lacks.
    Writes may pause until it has, then go on.
  - Nothing is lost: the other copies hold every acknowledged write.
  - Checked in rDB's simulator (`m10_d3_a_copy_behind_two_writeless_reopens_catches_up`) and on
    one node's storage (`a_copy_that_missed_two_writeless_generations_links_the_newest_onto_its_own`).
    Checked through a real open of its folder too
    (`m10_s2_59_a_copy_behind_two_writeless_reopens_catches_up_through_a_real_open`).
- **The host is starved** (CPU or disk saturated by other work). Timers run late, so writes
  can pause and then recover once the host has room.
- **rEtcd stalls for more than about 2 s,** for example during its own leader election. Node
  1's permission to write can run out. Writes resume once it is granted again. Tuning that
  margin is planned.

### Known limits in this release

- **Writes pause while a copy is rebuilt after the owner dies.** This happens when history was
  trimmed, a copy was down for longer than the trimmed history covers, and then the owner died.
  The one copy left owns the partition read-only until the other copy has a snapshot and has
  caught up. Until then writes are refused `RECOVERY_READ_ONLY`, naming the copy being rebuilt
  ("When writes pause"). How long that takes grows with the partition's size. `retry_after` is
  a fixed 5 s poll hint, not an estimate: rDB cannot yet count a partition's bytes cheaply
  enough to give one.
- **The same pause follows `admin promote --drop`** when the copy left behind is behind the
  trimmed history. Reads keep working through the rebuild. Once the copy has caught up, the
  owner re-plans with it to take writes again. That re-plan fences the partition first, so a
  read may get `LEASE_EXPIRED` (retry after recovery) for about 2 s. During the re-plan (about
  a second), writes are refused with retryable, no-mutation errors (`UNAVAILABLE`,
  `LEASE_EXPIRED`, `GENERATION_CHANGED`, `PROTECTION_PAUSED`); retry them.
- **A move whose new copy makes no progress for 90 s is given up.** A move's new copy catches
  up one record per round trip. Copying a long history is progress, however long it takes.
  The clock counts only time in which the copy gets no closer to the head. That happens when
  writes arrive faster than one record per round trip, or when the link to the new copy is
  slow. The owner then gives the move up and the old copy stays. `admin move` says the new
  copy "made no progress for 90 s", and names write load or a slow link. Run the move again
  when the load drops or the link recovers. Faster, batched catch-up is a follow-up for
  workstream C (snapshot transfer).
- **A silent standby that was already kept can pause writes for up to 2 s at a join.** A
  move's new copy, or a standby just added, is never waited on: if it cannot be reached, the
  join goes on without it (A-R460). A standby that was already in the partition, for example
  a node that restarted and came back as a standby, is still asked, because its answer is how
  a copy that went its own way is caught (B3). If it goes silent, the join waits for it until
  its 2 s window ends, and writes pause until then.
- **Each node keeps up to about 80 bytes per record of each partition it holds in memory.**
  There are two checksum lists, about 40 bytes per record each:
  - Every node keeps one for each partition it holds. A join reads it, so a join pauses
    writes for well under 0.3 s at 20,000 records instead of reading every record (A-R461).
    After a restart it starts at the current generation's first record, not at seq 1.
  - A node that has been the source of a catch-up, such as an owner during a move, keeps a
    second one for that partition, so the last step pauses writes briefly too (A-R458). It
    stays after the catch-up.

  So plan for about 80 MB per 1 million records on each node.
  Neither list is trimmed or bounded yet.
- **A database of 3 to 8 node processes can now be formed with no shared folder, one node per
  machine, but only tested on one machine.** There are two ways to make one:
  - `rdb_node --form` (what `lr up` runs) forms it once, in one process, in one folder. Each
    node process then opens its own `nodes/<n>` in that shared folder.
  - `rdb_node --declare --control E --partitions P --peers 1=ADDR,...,K=ADDR` writes only the
    control records and a formation record that names the database (ADR-rdb-0022). K is 3
    to 8. It writes one `nodes/N` record per node: its address and its machine
    (ADR-rdb-0023). `--machines N=LABEL,...` names a node's machine: 1 to 63 bytes of
    `[a-z0-9._:-]` after lowercasing. Unset, the machine is the address's host as parsed
    (`[0:0:0:0:0:0:0:1]` gives `::1`, `DB-A.example.` gives `db-a.example`). Two nodes on one
    machine are refused: the same label, or the same host whatever the labels say (two
    spellings of one IP, such as `[::1]` and `[0:0:0:0:0:0:0:1]`, are one host).
  - An address must be one a peer can dial, since a node's declared address and machine are
    never rewritten (only the node's own app address can change, at its open: see `route`
    below). The port is 1
    to 65535. The host is one of:
    - a four-octet IPv4 address, or an IPv6 address in brackets, that is not unspecified,
      broadcast or multicast;
    - a host name, checked against a whitelist: only ASCII letters, digits, `-` and `.`;
      after one trailing dot is removed, 1 to 253 bytes of labels of 1 to 63 bytes each, none
      empty and none starting or ending with `-`; and the last label starts with a letter.

    Anything else is refused, with nothing written. For example: port 0, `[::gg]`, `0.0.0.0`,
    `255.255.255.255`, `127.1`, `0xffffffff`, `..`, or a host holding a space or control byte.
  - Then make the certificates once, `rdb_node --gen-certs --cert-dir C --nodes K`, and start
    each node process with
    `rdb_node --node N --dir D --listen ADDR --peers ... --control E --cert-dir C`: its own
    empty `--dir`, `--listen` on its recorded address, the same `--peers`, and the same
    `--control` and `--cert-dir`. A node whose `--listen` or any `--peers` entry disagrees with
    the records is refused before it binds, naming the record. Partitions are placed round the
    ring: partition p's owner is node ((p - 1) mod K) + 1, and its copies are that node and the
    next two. The owner of each partition forms it when its three nodes are linked. Each folder
    ends up holding only its own `nodes/<n>`. The same `--declare` run again answers `already`.
    A different `--partitions`, node set or address is refused. Of two `--declare` runs that
    differ at the same moment, one is refused and writes nothing.
  - An embedded `Db` of a declared database runs exactly one node (`DbConfig::local` of one
    node); more is refused. It must set `DbConfig::addresses`: the address its listener is
    bound to, and every node's address as it was given them. The open compares them with the
    `nodes/` records, on every open (first, retry and restart). By then the open has created
    its folder (`DbConfig::dir`); it creates nothing inside it and writes nothing to the store
    before the check. `None` is refused too. Two kinds of refusal end differently:
    - The node-start check (`admin::node_start_refusal`), which `rdb_node` and `Db::open` both
      run, ends "nothing was started". It refuses an undeclared node, a store with no `nodes/`
      records, a missing record of its own, a listen or peer address that disagrees with its
      record (those name the record and both addresses), a peer that names a node with no
      record, and a declared node given no peer address.
    - The checks `Db::open` adds itself end "nothing but its folder was created": two local
      nodes, a store with no `nodes/` records, a plaintext control link when a record names a
      host that is not a loopback IP (`admin::control_tls_refusal`, section 3, "TLS to
      rEtcd"), the local node's record absent, and no `DbConfig::addresses`. They run before the node-start check, so on `Db::open` a store
      with no records, or a missing record of its own, ends this way.

    `Db::open` binds nothing itself: your listener is already bound when you call it. To
    refuse before binding, as `rdb_node` does, call `admin::read_formation`,
    `admin::read_nodes`, `admin::node_start_refusal` and `admin::control_tls_refusal` first. A store declared by an earlier
    build (no `nodes/` records) is refused; declare again on a new store.

  This can be run with up to eight processes on 127.0.0.1 to .8 of one host: each loopback
  address counts as its own machine. The tests run five to eight nodes this way in one
  process, and four `rdb_node` start paths. Five separate `rdb_node` processes have run in
  `scripts/docker-multihost.sh`'s Docker proof (#80 S2), each container on its own IP, all on
  one physical host. It has not been run on separate machines. A machine
  label is the operator's word: two labels on one box with two addresses are not caught.
  After `admin::rebalance`, copy skew is at most 1. Before a rebalance, a formed ring can be
  uneven by up to 3 copies per node on 6 or more nodes, and by 2 on 5. A node can be added and
  removed (section 4, "Adding and removing a node"). Ids are never reused, so a database has
  8 node ids for its whole life. TLS to rEtcd is in (section 3, "TLS to rEtcd"). A node
  process started on a folder of a database that was neither formed nor declared is still
  refused with "database not formed: ... Run lr up to form it". A whole-database open (`--form`, `lr up`)
  of a declared database is refused: its node processes form it.
- **A copy missed while the database is first formed never joins.** This happens when a node's
  report misses the first discovery window, for example when the host stalls during `lr up`.
  The partition then runs on 2 copies until a fix lands. Reads and writes keep working. Lose
  one more copy and the partition becomes read-only. For a declared database, an owner whose
  folder is lost after its first root and before any admitted write takes that root back on
  restart, with nothing lost (#137). One that may have admitted writes is refused and told to
  move the partition with `admin promote`.
- **With 2 of 3 copies down, an app can read but not write.** Node 1 then finishes its
  recovery with only its own copy. That is what `wait_ready`'s "node 1's recovery phase is
  Committed" (or `Rebuilding`) means here: the recovery is done, but with too few copies to take
  writes. So `wait_ready` never returns `Ok`, and the sample's `?` exits after 60 s.
  - `get` and `read` do not need `wait_ready`. To start for reads, treat
    `ReadyError::TimedOut` as "no writes yet" and keep the `Db`, instead of returning the error.
  - A write is refused `RECOVERY_READ_ONLY` ("reads still work; writes return when the lost
    copies are back"). Its `no_mutation` is true: this send wrote nothing (A-R401). Send it
    again later as a new write, not with `db.resend`. A resend reports `no_mutation` false, as
    every resend does, because an earlier send may have applied it: that one is resent.
  - Writes return once a second copy is back.
  - **Reads say when they come from a read-only recovery.** `GetOk::recovery_mode` and
    `ReadOk::recovery_mode` are true whenever the partition serves read-only after a recovery
    with one copy, the old owner's included. Most at risk: after `admin promote` to a lone copy
    that was not the owner, reads serve that copy's prefix, so a write acknowledged just before
    the loss may be missing.
  - Seen in an embedded run with node 1's links to 2 and 3 held (`rdb_dev --hold 1-2,1-3`):
    `get` answered, `put` was refused as above.
- **A copy holding writes no other copy has keeps the partition read-only until they are
  back** (issue #105). After a failure, a live copy can hold records above the recovery's
  cutoff, and a client may have been told those writes succeeded. Writes then stay refused
  `RECOVERY_READ_ONLY`, naming the copy and its seqs, and `Db::node_status` shows
  `tail_refused` with an `adoption` state. Reads keep working.
  - `Adoptable`: the copy brings the records back by itself at the next re-plan, and writes
    return. Nothing to do. The refusal says "writes will return on their own".
  - `NotReady`: it should become `Adoptable` after a later re-plan. Wait.
  - `Refused` or `Unchecked`, or the copy is gone: writes stay refused until it returns or an
    operator runs `admin forget-tail --partition 1 --through H` (`Db::forget_tail`). That gives
    up seqs up to H **for good**. Giving up a tail that could still come back, `Adoptable`,
    `NotReady` or `Unchecked`, also needs `--give-up-live-copy`; forget-tail refuses it
    without that flag. Only a `Refused` tail needs no flag. A holder the ledger names that no
    repair has checked yet counts as `Unchecked`. Design specification §8.5.9 has every form
    and refusal.
  - **Do not wipe or rebuild the node named**, or those seqs may be gone.
  - A brought-back record may be a write whose client saw an error or no answer. It becomes
    visible. A resend with `db.resend` is deduplicated only inside the dedup retention window
    (24 hours by default, `DbConfig::dedup_retention`). Adoption does not restart that window,
    so a tail adopted late in it can lose its dedup rows soon after, and a resend then could
    apply twice (design specification §8.5.10).
  - `Trimmed` (issue #61): the history needed to adopt the tail is trimmed, so it cannot come
    back. Giving it up still needs `--give-up-live-copy`, and forget-tail's refusal names the
    whole command.
- **A copy whose snapshot the history budget keeps cutting short needs an operator** (issue
  #61). Under heavy writes and a small `history_budget_bytes`, the budget can trim past a
  snapshot transfer before it finishes. The source restarts it, and after 3 in a row it stops
  and sets `needs_operator` in `Db::node_status()` on that node: "copy N cannot be rebuilt from
  node M: the history budget overran its snapshot transfer 3 times in a row; ...". It is
  logged `history_budget_gave_up` (warn). To change the history budget, reopen the `Db` with a
  larger `history_budget_bytes`: the budget is fixed when the node starts. Reducing writes alone
  does not clear an existing give-up. A newer generation clears it without restart and logs
  `history_budget_give_up_cleared`, so a later snapshot request is offered again. A caught-up
  release also clears it, silently.
  The budget is a hard cap except for holds: staging, installing, recovering, landing and an
  answered inventory (up to 10 minutes). A degraded rebuild also keeps History from its cutoff
  while F1 stays `Rebuilding`, for up to max(`history_keep`, inventory pin), 30 min at the
  defaults. Each round held that way logs `history_trim_held_rebuild{cutoff, floor_was}`
  (info); past the limit the cap applies again, logged once `history_trim_rebuild_hold_expired`
  (warn). The activation needs the record at the cutoff, so a trim past it makes the primary
  refuse its own activation.
- **A copy that held writes past a trimmed history needs an operator** (issue #61). Shown when
  `PartitionReady.degraded` (`Db::readiness`) or a `needs_operator` in `Db::node_status()` is
  set, and by the warn `copy_needs_forget_tail{node, partition, copy, from, head, through,
  command}` on that copy's node. The partition still takes writes on its other copies. The named
  copy cannot be rebuilt, because it holds records no other copy has, and history needed to
  bring them back has been trimmed. It happens only on a partition whose record an older build
  wrote and that has committed no writable generation since.
  - To let it rejoin, run on the owner:
    `admin forget-tail --partition P --through H --give-up-live-copy`, with the H the warn
    names. The copy is then rebuilt from a snapshot and returns by itself.
  - **THIS CAN LOSE ACKNOWLEDGED WRITES.** Seqs above the partition's cutoff, up to H, on that
    copy are deleted for good. Some of them may be writes your app was told succeeded (`Ok`
    without `wait_durable`). Before running it, read what that copy holds, if you need it
    (`rdb_storage::dump` on a stopped node, or a backup). Do not wipe or rebuild the node first:
    that loses the same records without the check.
  - If `degraded` still names the copy after the command was accepted, run the same command
    again. An accepted forget-tail's re-plan can still commit read-only, for example with too few
    copies.
- **A write can be durable and still be answered `UNKNOWN_OUTCOME`.** The owner re-plans a
  partition when a copy rejoins, and during a move or a refill, and a put can be in flight
  when it does. Every re-plan answers that put the same way. If the re-plan keeps the put, the
  answer is `Ok` with `outcome` `RecoveredApplied` and the `generation` the put was sent under
  (issue #111). If the re-plan cannot tell, or the put had already published and was waiting
  on its last check, the answer is still `UNKNOWN_OUTCOME`. Treat that as "may have applied":
  ask `db.status`, send it again with `db.resend`, or read the key back. Never send it again
  as a new write.
- **Damaged data on one node is reported, not repaired.** If one node's stored data is corrupt,
  rDB does not move ownership to a clean copy. Reads and writes that reach it fail with an
  `Unavailable` error whose message says `storage read fault Corrupt`. You never get a wrong or
  missing value instead. Moving to a clean copy comes with a later release (rejoin and recovery).
- **A damaged map or set entry: write over it first.** A read that reaches it fails with
  `CORRUPT_HISTORY`. Repair it with a write that names its key:
  - a map: `put` the key again (or `del` it);
  - a set: `del` the member, or `del` then `add` it in one write.

  That repairs the one entry and keeps every healthy one (ADR-rdb-0013). In `rdb_dev`,
  `admin repair-element map|set <object> <K>` does this: it deletes key `K` only if it is there,
  and answers `CONDITION_FAILED` if it is not.
- **Finding the bad key.** The error does not name it; a later release will. Until then, read
  one entry at a time, `db.read(object, Look::Members { after, limit: 1 })`, with `after` set to
  the key you read last (`None` to start). The read that fails is the entry right after the last
  good key. Your app's own record of its keys says which key that is.
- **What a write does not repair.** An `add` or a `need` on a damaged set member succeeds and
  leaves it damaged. A damaged root no write repairs.
- **Clearing an object.** `db.write(object, Change::Clear, None)` (rdb_dev `admin clear`)
  deletes the object when its root **or any one entry** is damaged. **It deletes the whole map
  or set, healthy entries too.** To keep the rest:
  - a damaged entry: write over it first, as above, instead of clearing;
  - a damaged root: copy the healthy entries out first with the walk above. When a read fails,
    carry on from the next entry with `after` set to the bad key. Then clear.
- **Nothing in this build repairs a newer build's record.** An entry damaged in header byte 0 or
  3 reads as a newer build's, and so does a real newer build's entry. A write that names it, a
  full read of the object, and a clear of it are all refused `INCOMPATIBLE_VERSION`, with
  nothing changed. Open the folder with the newer build that wrote it. Repairing one such entry
  (`repair_element`) comes with a later release.
- **Rolling back to an older build is not always possible.** Each build refuses a folder at a
  newer format than it reads, and its error names the format range it reads.
  - A folder this build creates is format 3, so a format-2 build refuses it.
  - An older folder moves up when this build writes into it something an older build would
    misread. An ack floor or an epoch revocation moves a format-1 folder to 2. A possible-loss
    record (#177) moves a format-1 or format-2 folder to 3. Acking that record clears it, but
    the folder stays at 3.
  - So roll back only onto a folder at a format the older build reads. Otherwise, restore a
    backup taken before the upgrade.
- **An older build cannot open a folder after this build wrote `partitions/1`.** This build
  writes that record with its member list (layout 4). A build without layout 4 reads it as
  undecodable and refuses the open (`Undecodable`), and keeps refusing. Run this build or a
  newer one. After an `admin move`, do not roll back to a build before moves (M11) either: it
  reads layout 4 but plans nodes 1 to 3 at the open, so it leaves the moved copy out.
- **This build's upgrade is one-way, and the whole cluster stops and restarts together**
  (issue #105). Its first recovery writes `partitions/1` at layout 6, which an older build reads
  as undecodable. Its node protocol is the version in `PROTOCOL_VERSION` (14 at this commit: 10 for
  issues #107 and #87, 11 for issue #61's snapshot wire, 12 for #147 and #148, 13 for #244's
  membership and refill, and 14 for #238's possible-loss ack, status and restored holdings), and the handshake refuses any other version, from nodes and app
  processes alike, so nodes on different builds never link.
  Roll back only by restoring a backup taken before the upgrade. A partition that already held
  such a tail at upgrade time may need `admin forget-tail` once. The S4 protocol bump, which
  came with adding and removing a node, is one more reason the whole cluster upgrades together.
- **A restarted secondary rejoins by itself,** as a standby first: writes pause briefly, then
  resume ("When writes pause" above). **Embedded only: a restarted owner stays out until the
  folder is opened again.** That is node 1 restarted inside this open (`Db::restart_node`);
  see section 5. With three processes, a restarted owner process comes back and serves with no app reopen: writes
  were refused for 3.6 s (`lr restart 1`, local-cluster.md section 5).
- **Moving ownership off a dead node: `db.promote(NodeId(2), None)`** (`lr promote 2`, rdb_dev
  `admin promote 2`). Node 2 becomes the owner and keeps two copies, its own and node 3's.
  It first waits out node 1's permission to write, so it takes a few seconds. An app-only `Db`
  can promote too. A node commits a promote only with the plan the promoter stored in rEtcd
  (`operations/<tag + revision>`, where the revision is the promote's own `Fencing` write), and
  only on a fence its own reads of `partitions/1` and the old owner's grant prove true.
  Starting a promote needs rEtcd write access to `partitions/`, `grants/` and `operations/`.
  An app holding only an rDB link certificate cannot choose or change a promote's plan. A
  copy move or rebuild is different: the owner finishes it with its own rEtcd access, so the
  app's certificate is the whole check. Only an admin app may send one (`rdb_node
  --admin-apps`; `NetConfig::admin_apps`). Unset or empty, no app may (ruling A-R480). `admin`
  is the dev launchers' name: `lr` passes it, and `lr` and `rdb_dev` run as it. A production
  node lists its operator apps. Another app's move or rebuild is refused with
  `INVALID_ARGUMENT` and changes nothing.
  Once a promoter has stored its plan, any node that can read rEtcd can finish that same
  stored plan, on a node and at a time the sender picks. That is harmless: it is the
  promoter's own plan.
  - **Wait for `promote` to answer before running it again.** A rerun while the earlier run is
    still committing (up to about 15 s) can cancel that run's commit. This costs time, not
    safety. The earlier run then answers one of three things:
    - Ok, when the other run dropped the same node. It reports the generation that committed.
    - "another promote is running; promote again", when the rerun came before the earlier run
      sent its plan. Promote again.
    - "another promote committed instead …", when the other run dropped a different node or
      made a different node the owner. Run status before promoting again.
  - **Upgrade every node before you use `promote`.** A node built before issue #70 still
    trusts a plan sent to it directly.
  - **The dropped node is added back automatically when it starts again, while the owner that
    committed the drop keeps running; a partition holds at most three regular copies, and a
    move briefly adds a Shadow.** A reopen does not
    bring it back: the heal pins only the members `partitions/1` names, and the new owner does
    not know the node was dropped. It stays left out until `admin rebuild N` takes it back
    (with nodes in other processes, `lr rebuild N`, which also restarts it).
  - **After every node restarts, a promote still works,** even with the owner's copy lost.
    `partitions/1` keeps the member list and each member's role (record layout 4), and a
    promote plans from it.
  - **A record an older build wrote has no member list yet.** This build adds one at its first
    recovery: the open's heal, or a promote. Until then, a promote of a node that restarted
    while the owner is down answers `Unconfigured` ("node N holds no configuration since its
    restart"). The way round: bring back the owner's node, or promote a node that has not
    restarted since the owner stopped.
  - **The old owner says "moved" within about a second.** While the promote waits out its
    permission to write, a live old owner can still take writes until it sees the freeze or
    that permission runs out. After that, and while it is still cut from rEtcd, it answers
    `LEASE_EXPIRED`. Once the promote is done, the old owner answers `NOT_PRIMARY` naming the
    new owner (`hint`), with `no_mutation` true. It re-reads the owner record every 250 ms
    until then. Either answer means nothing was written: send again, as its step says. Its log
    shows `host_owner_learned`.
- **On a very slow or overloaded machine, an open can fail with a "blocked" error**
  (`ReadyError::Blocked`) when a copy answers too late. Open the folder again. If that open is
  blocked too, it is not the machine: stop and report it with the message. An automatic retry
  is planned.
- After a same-process restart, `ReadyError::Blocked` is final except while the owner is
  re-planning at a restarted copy's new boot (#202). The open then waits up to its `within`
  for that re-plan, and answers `Blocked` with the same text if it does not land.

## 6. When an open is refused

`Db::open` returns `OpenError`; `wait_ready` returns `ReadyError` (in `rdb_api::db`). Match on
them. Nothing below removes data from the folder.

A refused call (`put`, `get`, `read`, `write`, `status`) returns `ApiError`. Its text, `{}`, is
`NAME (detail; next: step)`: the step is what to do now. `ApiError::next_step()` gives the step
alone, and `ApiError::explain()` gives the detail with it. For example, a refusal while the
database is not serving says `UNAVAILABLE (...; next: the database is not serving right now:
wait a few seconds and try again; ...)`.

`ApiError`'s fields stay public to read, but it has a private one too (#134), so code outside
`rdb_api` cannot build one with a struct literal. Build one with its constructors:
`ApiError::new(kind, detail)`, `ApiError::invalid(detail)` or `ApiError::from_kernel(&error)`,
then `with_retry_after` when needed. SBX had no such literal (checked 2026-11-20).

**Refused for good.** No open of this folder, against this rEtcd, will ever succeed. Retrying
does not help; the "what to do" column does.

| Error | When | What to do |
|---|---|---|
| `OpenError::Mismatch` | The folder and the rEtcd do not belong together: the rEtcd was cleaned, restored, or is another cluster; or a new folder meets an rEtcd that already serves another one | Point at the right rEtcd, or start a separate rEtcd |
| `OpenError::Stale` | The folder is an old copy: the rEtcd records a newer generation than any copy here holds | Do not delete this directory: its acknowledged writes are intact. Open the folder, or restore the backup, that holds the generation the message names |
| `OpenError::Unbound` | A copy holds data but names no rDB instance. Either the whole folder was made before M10 (M9's `rdb_dev --keep`), or the other copies name one and this copy lost its binding | M9 folder: open it with the M9 build, or start a new folder; M9 dev data is not migrated. Lost binding: restore that copy from a backup of this folder. For a node process, you can instead empty that copy and start the node again; it rejoins from the other copies |
| `OpenError::CopyMissing` | One of the folder's `nodes/<n>` directories is missing or empty while another holds data | Restore that directory from where it came from |
| `OpenError::Counter` | The folder's open counter is used up (2^23 opens, `admin::MAX_OPENS`), or holds a value this build does not write | Used up (the message says "the most one directory may have"): start a new folder. A value this build does not write (the message says "is not an open counter"): do not delete the folder, its acknowledged writes are intact; stop and report it with the message |

A `Stale` whose message says "the open counter marks generation N activated" means a later
open already served that generation, so this copy cannot catch up to it. A crash during the
commit of a reopen is not that case: the next open finishes the commit and serves, with
nothing to do. Neither is a power loss right after a reopen's commit: node 1 makes the new
generation durable before the counter can mark it. One exception remains: two crashes in a
row, the second during the reopen that followed the first, can leave a `Stale` on a folder
that lost nothing. Opening again gives the same refusal. Do not delete the folder: stop and
report it with the message.

**Not in this open.** Retrying in the same `Db` does not help; a new open may.

| Error | When | What to do |
|---|---|---|
| `ReadyError::Heal` | The reopen's repair failed. The message says why: for example, the last run's grant is still held by another open of this folder's data | Do what the message says (often: shut that other open down), then open again |
| `ReadyError::Stopped` | Node 1 restarted in this open | Shut this `Db` down and open the folder again |
| `ReadyError::Blocked` | The open's recovery stopped before the owner (the message names its node) took writes; the message names why (often a copy answered too late) | Shut this `Db` down and open the folder again, once. If that open is blocked too, stop and report it with the message; do not retry in a loop |
| `ReadyError::Faulted` | The owner (the message names its node) stopped on a fault, and it takes no writes in this open; the message carries the fault (a storage or link step that failed, say) | Shut this `Db` down and open the folder again, once. If that open stops the same way, stop and report it with the message; do not delete the folder |

**Not fixed by opening again.**

| Error | When | What to do |
|---|---|---|
| `ReadyError::Quarantined` | The copies' histories disagree, so the owner (the message names its node) takes no writes. The acknowledged data is kept | Do not delete the folder, and do not keep opening it. Run `admin rebuild N` (`Db::rebuild`) for a copy whose history disagrees: it takes that copy out and back, wiped aside. A rebuild of a copy the quarantine does not name is refused and names the ones it does. A write refused while quarantined carries the same text. It happens only if two copies hold different valid records at one position, which fencing prevents |

**Fix the cause first.** Opening again unchanged gives the same error; the "what to do"
column says what to change before the next open.

| Error | When | What to do |
|---|---|---|
| `OpenError::Io` | The filesystem refused: a wrong path, no permission, or a full disk | Fix what the message names, then open again |
| `OpenError::DedupCap` | `DbConfig::dedup_cap` is above the most allowed; nothing was started | Set it to at most the number the message names, or leave it unset |
| `OpenError::Config` ("the control store link is not TLS") | A declared database names a node off loopback, and the store you passed is plaintext. A node open has created only its folder; an app-only open creates nothing | Pass a `GrpcClient` under `TlsMode::MutualTls` (section 3, "TLS to rEtcd"), or `--control-tls` |
| `OpenError::Node` | A node did not start: a copy's storage refused to open, or a copy could not be bound or linked. Nothing was removed | A newer format: open the folder with the build that wrote it. A disk or permission error: fix it, then open again. Anything else, or the same error again: stop and report it with the message |

**Worth retrying.**

| Error | When | What to do |
|---|---|---|
| `OpenError::InUse` | Another open, in this process or another, holds the folder | Shut that one down first |
| `OpenError::Control` | rEtcd did not answer, or failed, a read or the open count the open needs (a leader change, say) | Open again once rEtcd is up |
| `OpenError::Bootstrap` | A new folder's first open could not set it up in rEtcd | Check that rEtcd is running and reachable, then open again |
| `ReadyError::TimedOut` | The node that owns partition 1 did not admit writes in time. The message names that node (its `owner` field: node 1 normally, node 2 after `lr promote 2`) and what it last answered | Shut down and open again, once. If it times out again, stop and report it with the message; do not retry in a loop |

What a `TimedOut` message says the owner last answered:

- "node N is not reachable from this process: no link to it is up": node N's process is not
  running, or cannot be reached. Start it.
- "node N answered no status look in that time (it may be busy ...)": node N was reached and did
  not answer. Wait longer.

`pilot_kv` prints `open refused: <Variant>: <detail>` and exits 3 for an `OpenError` or a
failed repair, and prints `not ready: ...` and exits 5 for `TimedOut`, `Stopped`, `Blocked`,
`Quarantined` and `Faulted`.

### An rEtcd directory from an older build

This is about rEtcd's data, under the `--dir` you gave `scripts/local-cluster.sh`, not your rDB
folder. Storage format 4 moved each rEtcd node's Raft log into its own database, `raft-log/`,
inside that node's data directory. **A node directory written by an older build (format 1 to
3) is refused, not upgraded.**

- The node exits with code 3 and logs `storage_open_failed` with a message explaining that the Raft log lives inside
  the state-machine database. The separate `store_pre_split_layout` event records the node's
  data directory in `path` and its old marker in `format_version` (0 when absent or unreadable). The check only reads, so the directory is left exactly as it was.
- Your app then sees rEtcd as down: `OpenError::Control` at open.
- **What to do:** run that rEtcd with the build that wrote it, or `clean` it and start fresh.
  Replacing a single node in a surviving compatible cluster requires a fresh node id.
- **`MissingLogStore`** means a node directory has only one of its two halves. Either
  `raft-log/` is missing or empty next to stored data, or `raft-log/` holds Raft state and the
  main database is missing or unbound. Restore the directory from where it came from. Do not make a new
  `raft-log/`: that would lose the node's vote.
- **`IdentityMismatch` naming `raft-log/`** means that `raft-log/` came from another node. Put
  back the node's own one.

**Format changes from here on (owner ruling, 2026-11-21).** From SBX's first real deploy on,
every storage format change must migrate in place at startup and support a rolling upgrade,
one node at a time. Until that deploy, a format bump refuses old folders with a typed error
and no migration, as format 4 does. ADR-0008 records the rule.

## 7. The pilot, `pilot_kv`

```bash
cargo run -p rdb-pilot -- --dir C:/my-app/data --control 127.0.0.1:28402,127.0.0.1:28412,127.0.0.1:28422 --write 1000 --verify --bench
```

| Flag | What it does |
|---|---|
| `--dir D` | The rDB folder, new or already holding data. Required |
| `--control E` | rEtcd client endpoints, comma-separated. Required |
| `--write N` | Put N new keys. Each acknowledged put is appended to `D/pilot_kv.journal` before the next |
| `--reopens K` | Shut down and open again, K times, after the writes. `--verify` and `--bench` run after the last |
| `--verify` | Read back every journalled key and check its value. `verified J/J`, or exit 4 |
| `--bench` | Read each journalled key once; print get p50 and p99 |
| `--ready-secs S` | How long to wait for ready (default 60); exit 5 after |
| `--log-dir L` | JSONL log folder (default `D.logs`). Logs carry counts, never keys or values |

Every open prints `ready ms=<open-to-ready> heal=<state>`; a reopen prints
`reopen <i> ready ...`. `heal=NotNeeded` is a new folder; `heal=Handed` is a reopen whose
repair finished.

Exits: 0 done; 1 a put or read failed; 2 bad arguments; 3 open refused, or a reopen's repair
failed (`open refused: <Variant>: ...`); 4 `--verify` found a journalled key missing or wrong;
5 not ready in time (`not ready: ...`).

The journal is written without buffering, so a killed process keeps every line it wrote. It is
not synced to disk, so it proves nothing about power loss. After a kill, `--verify` may also find
the one key after the last journalled line: that put was in flight. It is reported apart as
`unjournalled_present` and does not fail the check. A last line a kill cut short is left out
and said; the next `--write` drops it from the file before it appends.

### Measured on the dev host

`pilot_kv`, dev profile, three local rEtcd nodes, 2026-10-23:

| Run | Open-to-ready | Result |
|---|---|---|
| New folder, `--write 200 --verify` | 2.7-2.9 s | `verified 200/200` |
| `--write 300 --reopens 1 --verify --bench` | 2.7 s, reopen 5.7 s | `verified 300/300`; get p50 305 us, p99 629 us |
| Reopen after a kill mid-write, `--verify --bench` | 5.5 s | `verified 1246/1246`; get p50 280 us, p99 709 us |

### Ceilings: many reopens

Each open adds one level to the folder's history. Reads walk those levels, so they slow as the
count grows. rDB caps it (ruling A-R166):

- A reopen whose history is already 32 levels deep copies the merged data into a fresh level 1
  instead of adding a 33rd. No read walks more than 32 levels.
- That reopen blocks while it copies, once every 32 reopens. Measured on the dev host (dev
  profile, `snapshot_bench --flatten-keys`, 2026-10-22):

  | Keys | Copy time | Records copied | get p50 after |
  |---|---|---|---|
  | 1k | 40 ms | 2,311 | 3.0 us |
  | 10k | 356 ms | 20,311 | 2.6 us |
  | 100k | 3.05 s | 200,311 | 4.6 us |

  About 15 us per record copied.
- Just before the cap (32 levels, 1k keys): get p50 60 us, a 10-record page p50 178 us. At 1
  level: 3 us and 17 us.
- Not yet bounded: old levels are kept, so the folder grows by one full copy every 32 reopens
  until garbage collection lands (M11). The request-history chain still grows one level per
  reopen.

Source: `crates/rdb-storage/README.md`, "Chain-depth ceiling".

## 8. Container image (voter, data node and app)

`docker/Dockerfile` builds one image, `rdb-bf-node:dev`, with three executables:
`config-server` (the voter), `rdb_node` (the data node) and `rdb_dev` (the app):

```bash
docker build -f docker/Dockerfile -t rdb-bf-node:dev .      # from the repository root
docker run --rm rdb-bf-node:dev help
```

- `voter ...` runs `config-server` (the rEtcd voter) with the flags you give it; mount your own
  `config.toml` and manifest.
- `dev-voter` generates a one-voter, insecure rEtcd under `/data/voter` on first start and serves
  it: client port 7002, health `http://127.0.0.1:7004/health` (loopback only, inside the container; config-server refuses any other address). For development only (no TLS,
  allow-all). Mount a volume on `/data`.
- `data ...` runs `rdb_node` (one rDB data node) with the flags in the header of
  `crates/rdb-api/examples/rdb_node.rs`.
- `dev ...` runs `rdb_dev` as an app (`--nodes`, `--control`, `--control-tls`).
- `voter-init` writes a mutual-TLS voter set once: the signed manifest, `policy.toml` and
  `voter-N/config.toml`, from `rdb_node --gen-certs --control-cluster`'s certificates.
  `scripts/docker-multihost.sh` uses it for three voters and five data nodes, each on its own
  IP.
- The build needs `build-essential` and `libclang-dev` in the builder stage and sets no
  `LIBCLANG_PATH`. See `docker/README.md` for a worked run.

## 9. Change feed (read every committed change, in order)

`Db::changes` lets your app read one partition's committed transactions in order. It works from
any host: a node in your process, or one over the links, from an app that holds no copy as well as
from a node. **Over the links only an admin app may call it** (`rdb_node --admin-apps`,
`NetConfig::admin_apps`; `lr` runs as `admin`) until tenants are bound to certificates (#151); see
"Tenants" below. In the process that runs the nodes, any `Db` may. Every write of the call's
tenant comes back; a key-prefix filter is not offered yet.

Each write is physical: the stored key, with its group and object id parsed out, and the stored
value bytes. `FeedWrite.value` is `Some(bytes)`, the stored after-image, when the write stored a
value, and `None` when it deleted that stored key: remove that one key from your destination;
there is nothing to decode. A physical delete removes one stored key, not necessarily the whole
object, which may keep other keys. Decode a value with `rdb-value`: `envelope::open`, then
`cbor::decode` the payload. A `Db::put` value comes back as `Value::Bytes`. A page names its records' format; a client that does
not read that format is answered `INCOMPATIBLE_VERSION` (upgrade the client) rather than misreading
it. From `rdb_dev`: `changes <partition> [--from G:S:HEX] [--at N] [--max K]` (over the links it
runs as app `admin` by default).

Two uses it is built for:

- **Warm standby.** A process beside a secondary tails that node's copy (`Source::Node(n)`) and
  lays the partition's files out from the journal as it goes, so a standby is ready without
  asking the owner for anything.
- **The compactor.** It reads the feed into packs and uploads each pack once it is durable (see
  "Lasting effects" below).

```rust
use rdb_api::{FeedCursor, FeedPage, Source};

let mut cursor = FeedCursor::START; // or the cursor you stored last time
loop {
    match db.changes(partition, cursor, 256, Source::Owner)? {
        FeedPage::Records { records, next, more } => {
            for record in &records {
                apply_somewhere(record); // record.writes: group, object, key, value
            }
            store_with_your_effects(next); // the cursor, in the same write as the effect
            cursor = next;
            if !more {
                std::thread::sleep(poll_interval); // nothing new yet
            }
        }
        FeedPage::Behind { .. } => std::thread::sleep(poll_interval), // keep the cursor
        FeedPage::Trimmed { .. } => ask_another_copy_or_rebuild(),
        FeedPage::Rewound { to } => {
            retract_everything_above(to.seq); // rDB lost those records
            cursor = to;
        }
    }
}
```

- **The cursor.** A `FeedCursor` is the last record you applied: the generation stamped in its
  header, its `seq` and its digest. Store it with your effect, in one write, and pass it back
  unchanged. `FeedCursor::START` reads from the first record.
- **The answers.**
  - `Records`: whole records after the cursor, and `next`. A page returns at most `max`
    records (your argument, itself at most 256) and 4 MiB of them, but always at least one
    when one is due. Apart from that, a call examines at most 1024 records, counting the
    records it skips (other tenants' writes), and stops once the record bytes it has examined
    reach 8 MiB. It checks that before each read, so its last read can pass 8 MiB by one
    whole record. With `more` set, one of those caps stopped the page: call again at once
    from `next`. `next` is after the last record returned or skipped; a record left out
    because it would pass 4 MiB comes first on the next call. A page with no records can
    still have `more` set and a `next` that moved past skipped records; it is not the end.
    Only `more` unset means nothing more is held now.
  - `Behind`: the copy you asked has not got that far yet, or not that generation. Keep the
    cursor; wait, or ask another copy.
  - `Trimmed`: the copy does not hold the record you need (`floor` is the lowest it serves).
    Ask another copy, which may still hold it, or rebuild from your own source. No copy
    trims its `History` on a schedule yet (#61), but this answer can come today: a copy
    that does not hold your cursor's record, or the record a cut leaves you at, answers it,
    and that does not fault the copy. Handle it. (A record missing between the lowest the copy
    serves and what it may serve, met while paging, is damage instead: see below.)
  - `Rewound`: **records above `to` are not on this copy's history**, usually because a
    promote cut records you have already applied. It can also mean the copy cannot place your
    cursor's generation on its chain; `to` is then `FeedCursor::START`, a longer replay than
    needed, never a gap. That holds only while the copy still holds seq 1: when its `floor` is
    above 1 it answers `Trimmed { floor }` instead, since a replay from the start would have a
    gap. A cursor whose record the copy still holds, at the same stamp and
    digest, is served instead, even after a later generation linked above it. Undo what you
    applied above `to.seq`, then go on from `to`. A consumer that ignores this keeps data rDB
    has lost.
  - `CORRUPT_HISTORY` error: this copy holds your cursor's position with another digest
    (the cursor may come from another partition, the copies may have diverged, or the record
    may be damaged), or a stored key in any record the call scans does not parse (keys are
    parsed before the tenant filter, so another tenant's record counts too); or the copy's
    stored history is damaged (a record unreadable, misplaced, not matching its digest, or
    missing below what it serves), and then that node stops serving and every call to it
    hears the fault. The history at this copy is unreadable from this cursor: read from
    another copy (the owner or another member), or rebuild from your own source, and report
    it. Only a feed reply says that; a put, a get or a status read at that node hears the
    owner-fault step (ask the write's status once another node takes over). The fault names
    the record's seq, never its digests: those are only in that node's local log line
    `feed_record_digest_mismatch`.
- **Which copy.** `Source::Owner` reads the owner, up to what it has published. `Source::Node(n)`
  reads node `n` alone, so the owner does no work. A regular secondary serves up to what it has
  applied, which can be ahead of the owner's published position.
- **The secondary's bound (R2).** A secondary serves only while its own read of
  `partitions/{p}` in rEtcd began within the grant (`grant_millis`, 6 s by default), names the
  generation it holds and pins it as a regular copy. Cut off from rEtcd, it stops within about
  one grant, even while its old owner still talks to it. A call that finds no read within the
  grant starts one and waits for it, up to half a second, so a consumer that polls less often
  than once a grant is still served; only if rEtcd does not answer in that time is it refused
  `UNAVAILABLE`: call again. A shadow, or a copy still landing a new generation, answers
  `UNAVAILABLE` too: call again.
- **A copy that holds no current copy says so, for good.** A node that `partitions/{p}` leaves
  out (dropped while it was cut off from the owner, say) or that never held the partition
  answers `UNAVAILABLE` with rule `Definitive`, naming the generation that left it out and the
  owner: "read from the owner or another member". Switch source; calling that node again
  answers the same until it is a member again. An owner whose grant does not admit refuses
  as a write's admission would, usually `LEASE_EXPIRED`, with no hint naming the new owner.
  Right after a promote the new owner answers `LEASE_EXPIRED` until it holds its grant: call
  again. An old owner the promote left out keeps answering so: on that answer, `Source::Owner`
  re-reads who owns the partition for the next call only, so call again and that call reaches
  the new owner; with `Source::Node` of the old owner, switch to `Source::Owner` or another
  copy.
- **Lasting effects wait for durability.** A record from a secondary, or a just-published one,
  may still be cut by a promote, and you then get `Rewound`. A consumer whose effect cannot be
  undone, such as a compactor that uploads packs to S3, calls `Db::wait_durable` on a pack's last
  record before uploading it.
- **One feed per partition.** A feed is one partition's order. Reading several partitions means
  one cursor each, and there is no order between them.
- **Tenants (Q3).** The feed returns only the writes of the call's tenant, the tenant of its
  identity, as every other call uses. A record with none of them is skipped, and `next` still
  moves past it. **Over the wire a tenant is asserted by the caller, not proved** (#151 tracks
  binding it to a certificate). So, by the owner's ruling of 2026-11-20, a node fails closed:
  it serves the feed over the links only to another node or an admin app, which may read every
  tenant. Any other app is refused `INVALID_ARGUMENT` (no mutation) with "the change feed needs
  the admin certificate until tenants are bound to certificates (#151)", whatever tenant it
  names. This also keeps a plain app from mapping other tenants' write positions and digests
  through `next` and cursors. Do not give an app the admin certificate unless it may read every
  tenant.
- **A fault shows seq positions to any app.** A failed History read, an undecodable stored
  record, a record stored under another seq than its own, a stored record that does not match
  its digest, or a record missing between the retained floor and what the copy may serve faults
  the node. A malformed User key is different: it is refused to that caller only and faults
  nothing. The fault names the offending sequence positions, never a digest or a value. The
  fault is the node's, not one partition's: its status carries the same text whichever
  partition is asked about. Any authenticated app may read status over the links, by
  `WireMsg::Inspect`. `Db::node_status()` and `Db::node_status_in(partition)` ask only the nodes
  this process runs, so in an app-only process they return no nodes. So an app can learn sequence positions in other
  tenants' history, but no content. That holds until #154 scopes apps to their certificates (owner
  ruling R-Q3 on #87: the caller's tenant, with this warning).

### Dedicated stores with large deletions

`StorageOptions::dedicated_data_delete_compaction` defaults to `false`. Enabling
it installs RocksDB's compact-on-deletion table collector on the `data` column
family. It marks an SST when a 128-entry window contains 64 deletions. The
ratio trigger is disabled. This open-time option applies to future table
creation on that member. WAL sync alone does not flush a memtable or schedule
a timed reclamation. A count-based trigger includes small unrelated values.
Keep general-purpose stores at the default unless measurements justify the
extra compaction I/O. On an inherited lineage, a protected absence marker
is a value and follows the usual ancestry retention rules.
